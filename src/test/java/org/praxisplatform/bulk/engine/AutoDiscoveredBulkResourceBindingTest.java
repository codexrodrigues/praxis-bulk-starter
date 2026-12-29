package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.persistence.Version;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.BulkDataSourceIsolationAutoConfiguration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkBindingContributionContext;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingContributor;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.bulk.web.AbstractBulkResourceController;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.annotation.WorkflowAction;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkFieldChanges;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.concurrency.ResourceVersionEtagService;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditions;
import org.praxisplatform.uischema.concurrency.ResourceVersionScope;
import org.praxisplatform.uischema.concurrency.ResourceVersionScopeProvider;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.mapper.base.ResourceMapper;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.repository.base.BaseCrudRepository;
import org.praxisplatform.uischema.service.base.AbstractBaseResourceService;
import org.praxisplatform.uischema.service.base.BaseResourceService;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.web.bind.annotation.PostMapping;

@Tag("unit")
class AutoDiscoveredBulkResourceBindingTest {

    private static final String RESOURCE_KEY = "workforce.tasks";
    private static final String ETAG_SECRET = "bulk-auto-binding-test-hmac-secret-32b";

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JacksonAutoConfiguration.class,
                    ValidationAutoConfiguration.class,
                    BulkDataSourceIsolationAutoConfiguration.class,
                    PraxisBulkAutoConfiguration.class
            ));

    @Test
    void executesUniformPerItemAndDomainCommandEndToEndViaAutoDiscoveryWithZeroManualResolver() {
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(BulkResourceBindingResolver.class))
                            .isInstanceOf(CompositeBulkResourceBindingResolver.class);

                    SampleTaskService service = context.getBean(SampleTaskService.class);
                    BulkOperationEngine engine = context.getBean(BulkOperationEngine.class);
                    InMemoryBulkStore store = context.getBean(InMemoryBulkStore.class);
                    ResourceVersionEtagService etags = context.getBean(ResourceVersionEtagService.class);
                    ObjectMapper mapper = context.getBean(ObjectMapper.class);

                    service.seed(1L, "Alpha", "OPEN", "initial note 1", 0L);
                    service.seed(2L, "Beta", "OPEN", "initial note 2", 0L);

                    String etag1 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 1L, 0L);
                    String etag2 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 2L, 0L);

                    // 1. UNIFORM_UPDATE (including CLEAR on nullable clearable field)
                    BulkOperationContext uniformCtx = ctx("workforce.tasks.bulk.update", BulkMode.UNIFORM_UPDATE);
                    BulkProposal uniformProp = engine.evaluateUniform(uniformCtx, new BulkUniformEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                    List.of(new BulkTarget<>("1", etag1), new BulkTarget<>("2", etag2)), null, null),
                            List.of(
                                    BulkFieldChange.set("status", mapper.getNodeFactory().textNode("IN_PROGRESS")),
                                    BulkFieldChange.clear("notes")
                            )
                    ));
                    assertThat(uniformProp.status()).isEqualTo(BulkProposalStatus.READY);
                    BulkExecution uniformExec = engine.confirm(
                            uniformCtx, new BulkConfirmationRequest(uniformProp.proposalId()), "idem-uniform-1");
                    assertThat(uniformExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
                    assertThat(service.get(1L).status).isEqualTo("IN_PROGRESS");
                    assertThat(service.get(1L).notes).isNull();
                    assertThat(service.get(2L).status).isEqualTo("IN_PROGRESS");
                    assertThat(service.get(2L).notes).isNull();

                    // 2. PER_ITEM_UPDATE
                    String etag1v1 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 1L, 1L);
                    String etag2v1 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 2L, 1L);
                    BulkOperationContext itemCtx = ctx("workforce.tasks.bulk.update-items", BulkMode.PER_ITEM_UPDATE);
                    BulkProposal itemProp = engine.evaluateItems(itemCtx, new BulkItemEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            List.of(
                                    new BulkItemChange<>("1", etag1v1, List.of(
                                            BulkFieldChange.set("notes", mapper.getNodeFactory().textNode("note A")))),
                                    new BulkItemChange<>("2", etag2v1, List.of(
                                            BulkFieldChange.set("notes", mapper.getNodeFactory().textNode("note B"))))
                            )
                    ));
                    assertThat(itemProp.status()).isEqualTo(BulkProposalStatus.READY);
                    BulkExecution itemExec = engine.confirm(
                            itemCtx, new BulkConfirmationRequest(itemProp.proposalId()), "idem-items-1");
                    assertThat(itemExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
                    assertThat(service.get(1L).notes).isEqualTo("note A");
                    assertThat(service.get(2L).notes).isEqualTo("note B");

                    // 3. DOMAIN_COMMAND
                    String etag1v2 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 1L, 2L);
                    BulkOperationContext cmdCtx = ctx("archiveTasks", BulkMode.DOMAIN_COMMAND);
                    BulkProposal cmdProp = engine.evaluateDomainCommand(cmdCtx, new BulkCommandEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                    List.of(new BulkTarget<>("1", etag1v2)), null, null),
                            Map.of("reason", "completed sprint")
                    ));
                    assertThat(cmdProp.status()).isEqualTo(BulkProposalStatus.READY);
                    BulkExecution cmdExec = engine.confirm(
                            cmdCtx, new BulkConfirmationRequest(cmdProp.proposalId()), "idem-cmd-1");
                    assertThat(cmdExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
                    assertThat(service.get(1L).status).isEqualTo("ARCHIVED");
                    assertThat(service.get(1L).notes).isEqualTo("completed sprint");

                    // 4. Strict RFC 9110 default rejects weak W/"<hmac>" ETag
                    String weakEtag2 = "W/" + etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 2L, 2L);
                    BulkProposal rejectedWeak = engine.evaluateUniform(uniformCtx, new BulkUniformEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                    List.of(new BulkTarget<>("2", weakEtag2)), null, null),
                            List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                    ));
                    assertThat(rejectedWeak.status()).isEqualTo(BulkProposalStatus.BLOCKED);
                    var weakItems = store.findProposalItems(
                            "default", RESOURCE_KEY, java.util.UUID.fromString(rejectedWeak.proposalId()), 10, null);
                    assertThat(weakItems.content().getFirst().diagnostics().getFirst().code())
                            .isEqualTo("BULK_PRECONDITION_REQUIRED");
                });
    }

    @Test
    void acceptsEdgeWeakenedStrongEtagWhenOptedIn() {
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, EdgeWeakenedEtagConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    SampleTaskService service = context.getBean(SampleTaskService.class);
                    BulkOperationEngine engine = context.getBean(BulkOperationEngine.class);
                    ResourceVersionEtagService etags = context.getBean(ResourceVersionEtagService.class);
                    ObjectMapper mapper = context.getBean(ObjectMapper.class);

                    service.seed(10L, "Gamma", "OPEN", "edge", 0L);
                    String weakEtag = "W/" + etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 10L, 0L);

                    BulkOperationContext uniformCtx = ctx("workforce.tasks.bulk.update", BulkMode.UNIFORM_UPDATE);
                    BulkProposal prop = engine.evaluateUniform(uniformCtx, new BulkUniformEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                    List.of(new BulkTarget<>("10", weakEtag)), null, null),
                            List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                    ));
                    assertThat(prop.status()).isEqualTo(BulkProposalStatus.READY);
                    BulkExecution exec = engine.confirm(
                            uniformCtx, new BulkConfirmationRequest(prop.proposalId()), "idem-weak-1");
                    assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
                    assertThat(service.get(10L).status).isEqualTo("DONE");
                });
    }

    @Test
    void failsClosedOnStaleVersionAndUnauthorizedTargetWithLocalizedDiagnostics() {
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class, DenyTargetTwoAuthConfig.class)
                .withPropertyValues(
                        "praxis.bulk.store=memory",
                        "praxis.bulk.i18n.default-locale=pt-BR"
                )
                .run(context -> {
                    SampleTaskService service = context.getBean(SampleTaskService.class);
                    BulkOperationEngine engine = context.getBean(BulkOperationEngine.class);
                    InMemoryBulkStore store = context.getBean(InMemoryBulkStore.class);
                    ResourceVersionEtagService etags = context.getBean(ResourceVersionEtagService.class);
                    ObjectMapper mapper = context.getBean(ObjectMapper.class);

                    service.seed(1L, "One", "OPEN", null, 5L);
                    service.seed(2L, "Two", "OPEN", null, 0L);
                    String staleEtag1 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 1L, 0L);
                    String validEtag2 = etags.create(ResourceVersionScope.GLOBAL, RESOURCE_KEY, 2L, 0L);

                    try {
                        LocaleContextHolder.setLocale(Locale.forLanguageTag("pt-BR"));
                        BulkOperationContext uniformCtx = ctx("workforce.tasks.bulk.update", BulkMode.UNIFORM_UPDATE);
                        BulkProposal prop = engine.evaluateUniform(uniformCtx, new BulkUniformEvaluationRequest<>(
                                BulkExecutionMode.SYNC,
                                new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                        List.of(new BulkTarget<>("1", staleEtag1), new BulkTarget<>("2", validEtag2)),
                                        null, null),
                                List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                        ));
                        assertThat(prop.status()).isEqualTo(BulkProposalStatus.BLOCKED);
                        assertThat(prop.diagnostics().getFirst().message())
                                .isEqualTo("2 de 2 registros selecionados falharam na avaliação.");

                        var items = store.findProposalItems(
                                "default", RESOURCE_KEY, java.util.UUID.fromString(prop.proposalId()), 10, null);
                        assertThat(items.content().get(0).diagnostics().getFirst().code())
                                .isEqualTo("BULK_VERSION_CONFLICT");
                        assertThat(items.content().get(0).diagnostics().getFirst().message())
                                .isEqualTo("O registro mudou. Atualize a seleção e avalie novamente antes de confirmar.");
                        assertThat(items.content().get(1).diagnostics().getFirst().code())
                                .isEqualTo("BULK_TARGET_UNAVAILABLE");
                        assertThat(items.content().get(1).diagnostics().getFirst().message())
                                .isEqualTo("Registro indisponível ou não autorizado para esta operação em lote.");
                    } finally {
                        LocaleContextHolder.resetLocaleContext();
                    }
                });
    }

    @Test
    void explicitContributorOverridesAutoDiscoveryAndDuplicateExplicitResourceKeyFailsClosed() {
        ObjectMapper mapper = new ObjectMapper();
        BulkResourceBinding<Long, SampleTaskFilterDTO> dummy1 = dummyBinding(mapper, RESOURCE_KEY);
        BulkResourceBinding<Long, SampleTaskFilterDTO> dummy2 = dummyBinding(mapper, RESOURCE_KEY);

        // Explicit contributor takes precedence over auto-discovered binding
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withBean("explicitContributor", BulkResourceBindingContributor.class,
                        () -> (BulkBindingContributionContext ctx) -> List.of(dummy1))
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkResourceBindingResolver resolver = context.getBean(BulkResourceBindingResolver.class);
                    assertThat(resolver.resolve(RESOURCE_KEY)).containsSame(dummy1);
                });

        // Two explicit contributors declaring the same resourceKey fail closed at startup
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withBean("firstContributor", BulkResourceBindingContributor.class,
                        () -> (BulkBindingContributionContext ctx) -> List.of(dummy1))
                .withBean("secondContributor", BulkResourceBindingContributor.class,
                        () -> (BulkBindingContributionContext ctx) -> List.of(dummy2))
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasFailed();
                    Throwable root = rootCause(context.getStartupFailure());
                    assertThat(root).isInstanceOf(IllegalStateException.class);
                    assertThat(root.getMessage())
                            .contains("Duplicate BulkResourceBinding key 'workforce.tasks'");
                });
    }

    @Test
    void acceptsIndividualBulkResourceBindingBeanAndRejectsDuplicateResourceKeys() {
        ObjectMapper mapper = new ObjectMapper();
        BulkResourceBinding<Long, SampleTaskFilterDTO> single = dummyBinding(mapper, RESOURCE_KEY);
        BulkResourceBinding<Long, SampleTaskFilterDTO> duplicate = dummyBinding(mapper, RESOURCE_KEY);

        // Single @Bean BulkResourceBinding<?, ?> works and takes precedence over auto-discovery
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withBean("singleBinding", BulkResourceBinding.class, () -> single)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkResourceBindingResolver resolver = context.getBean(BulkResourceBindingResolver.class);
                    assertThat(resolver.resolve(RESOURCE_KEY)).containsSame(single);
                });

        // Two distinct individual @Bean BulkResourceBinding<?, ?> with same resourceKey fail closed
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withBean("firstBinding", BulkResourceBinding.class, () -> single)
                .withBean("secondBinding", BulkResourceBinding.class, () -> duplicate)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasFailed();
                    Throwable root = rootCause(context.getStartupFailure());
                    assertThat(root).isInstanceOf(IllegalStateException.class);
                    assertThat(root.getMessage())
                            .contains("Duplicate BulkResourceBinding key 'workforce.tasks'");
                });
    }

    @Test
    void cachesSynthesizedFallbackEditableFieldsAcrossRepeatedResolutions() {
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkResourceBindingResolver resolver = context.getBean(BulkResourceBindingResolver.class);
                    BulkResourceBinding<?, ?> first = resolver.resolve(RESOURCE_KEY).orElseThrow();
                    BulkResourceBinding<?, ?> second = resolver.resolve(RESOURCE_KEY).orElseThrow();
                    assertThat(first.editableFields()).isNotNull();
                    assertThat(first.editableFields()).isSameAs(second.editableFields());
                });
    }

    @Test
    void autoDiscoveryCanBeDisabledViaProperty() {
        runner.withUserConfiguration(AutoDiscoveryAppConfig.class, StrictEtagConfig.class)
                .withPropertyValues(
                        "praxis.bulk.store=memory",
                        "praxis.bulk.auto-binding.enabled=false"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkResourceBindingResolver resolver = context.getBean(BulkResourceBindingResolver.class);
                    assertThat(resolver.resolve(RESOURCE_KEY)).isEmpty();
                });
    }

    private static Throwable rootCause(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static BulkOperationContext ctx(String opId, BulkMode mode) {
        return new BulkOperationContext(
                RESOURCE_KEY,
                opId,
                new CanonicalOperationRef("workforce", opId, "/api/tasks/bulk", "POST"),
                mode,
                ActionCollectionAtomicity.PER_ITEM,
                50,
                "default",
                "alice",
                "corr-auto"
        );
    }

    private static BulkResourceBinding<Long, SampleTaskFilterDTO> dummyBinding(ObjectMapper mapper, String key) {
        BulkDomainResourceAdapter<Long, SampleTaskFilterDTO> adapter = new BulkDomainResourceAdapter<>() {
            @Override public SampleTaskFilterDTO readFilter(JsonNode filter) { return new SampleTaskFilterDTO(); }
            @Override public List<Long> selectBulkIdentities(SampleTaskFilterDTO f, Collection<Long> inc, Collection<Long> exc, int max) {
                return List.of();
            }
            @Override public String currentVersion(Long id) { return "v0"; }
            @Override public Candidate evaluate(Long id, String expected, List<BulkFieldChange> changes,
                                                ResourceMutationContext ctx, BulkEditableFields fields) {
                return new Candidate("v0", mapper.createObjectNode(), mapper.createObjectNode());
            }
            @Override public void update(Long id, String expected, JsonNode candidate, ResourceMutationContext ctx) {}
        };
        return new BulkResourceBinding<>(key, adapter, BulkIdentityCodecs.longs(), null, Map.of(), Map.of());
    }

    @Configuration(proxyBeanMethods = false)
    static class StrictEtagConfig {
        @Bean
        ResourceVersionEtagService etagService() {
            return new ResourceVersionEtagService(ETAG_SECRET, false);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class EdgeWeakenedEtagConfig {
        @Bean
        ResourceVersionEtagService etagService() {
            return new ResourceVersionEtagService(ETAG_SECRET, true);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DenyTargetTwoAuthConfig {
        @Bean
        BulkAuthorizationGuard bulkAuthorizationGuard() {
            return new BulkAuthorizationGuard() {
                @Override
                public boolean isTargetAllowed(BulkOperationContext context, Object domainId) {
                    return !Long.valueOf(2L).equals(domainId);
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AutoDiscoveryAppConfig {
        @Bean
        jakarta.servlet.http.HttpServletRequest mockHttpServletRequest() {
            return new org.springframework.mock.web.MockHttpServletRequest();
        }

        @Bean
        jakarta.persistence.EntityManagerFactory stubEntityManagerFactory() {
            jakarta.persistence.EntityManager stubEm = (jakarta.persistence.EntityManager) Proxy.newProxyInstance(
                    jakarta.persistence.EntityManager.class.getClassLoader(),
                    new Class<?>[]{jakarta.persistence.EntityManager.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> args != null && args.length == 1 && proxy == args[0];
                        case "toString" -> "StubEntityManager";
                        case "isOpen" -> true;
                        case "isJoinedToTransaction" -> false;
                        default -> null;
                    });
            return (jakarta.persistence.EntityManagerFactory) Proxy.newProxyInstance(
                    jakarta.persistence.EntityManagerFactory.class.getClassLoader(),
                    new Class<?>[]{jakarta.persistence.EntityManagerFactory.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> args != null && args.length == 1 && proxy == args[0];
                        case "toString" -> "StubEntityManagerFactory";
                        case "isOpen" -> true;
                        case "createEntityManager" -> stubEm;
                        default -> null;
                    });
        }

        @Bean
        ResourceVersionScopeProvider resourceVersionScopeProvider() {
            return () -> ResourceVersionScope.GLOBAL;
        }

        @Bean
        SampleTaskService sampleTaskService() {
            return new SampleTaskService();
        }

        @Bean
        SampleTaskController sampleTaskController(SampleTaskService service) {
            return new SampleTaskController(service);
        }
    }

    static class SampleTaskEntity {
        Long id;
        String title;
        String status;
        String notes;
        @Version
        Long version = 0L;

        SampleTaskEntity() {}

        SampleTaskEntity(Long id, String title, String status, String notes, Long version) {
            this.id = id;
            this.title = title;
            this.status = status;
            this.notes = notes;
            this.version = version;
        }

        SampleTaskEntity copy() {
            return new SampleTaskEntity(id, title, status, notes, version);
        }
    }

    static class SampleTaskResponseDTO {
        public Long id;
        public String title;
        public String status;
        public String notes;
    }

    static class SampleTaskUpdateDTO {
        @BulkEditable(modes = {BulkMode.UNIFORM_UPDATE, BulkMode.PER_ITEM_UPDATE})
        @NotBlank
        public String status;

        @BulkEditable(modes = {BulkMode.UNIFORM_UPDATE, BulkMode.PER_ITEM_UPDATE}, allowClear = true)
        @Schema(nullable = true)
        public String notes;

        public String internalNote;
    }

    static class SampleTaskFilterDTO implements GenericFilterDTO {}

    @ApiResource(value = "/api/tasks", resourceKey = RESOURCE_KEY)
    @BulkResourceOperations(protectedUpdateFields = {"id", "version"})
    static class SampleTaskController
            extends AbstractBulkResourceController<
                    SampleTaskResponseDTO, Long, SampleTaskFilterDTO, SampleTaskUpdateDTO, SampleTaskUpdateDTO> {

        private final SampleTaskService service;

        SampleTaskController(SampleTaskService service) {
            this.service = service;
        }

        @Override
        protected BaseResourceService<
                SampleTaskResponseDTO, Long, SampleTaskFilterDTO, SampleTaskUpdateDTO, SampleTaskUpdateDTO> getService() {
            return service;
        }

        @Override
        protected Long getResponseId(SampleTaskResponseDTO dto) {
            return dto == null ? null : dto.id;
        }

        @PostMapping("/bulk/archive")
        @WorkflowAction(id = "archiveTasks", title = "Archive tasks", scope = ActionScope.COLLECTION)
        @BulkOperation(mode = BulkMode.DOMAIN_COMMAND, evaluationOperationId = "evaluateArchiveTasks",
                atomicity = ActionCollectionAtomicity.PER_ITEM)
        @Operation(operationId = "archiveTasks")
        public void archiveTasks() {
            // Test declaration stub for auto-discovery
        }
    }

    static class SampleTaskService
            extends AbstractBaseResourceService<
                    SampleTaskEntity, SampleTaskResponseDTO, Long, SampleTaskFilterDTO, SampleTaskUpdateDTO, SampleTaskUpdateDTO> {

        private final Map<Long, SampleTaskEntity> store = new ConcurrentHashMap<>();

        SampleTaskService() {
            super(inMemoryRepositoryProxy(), SampleTaskEntity.class);
        }

        void seed(Long id, String title, String status, String notes, Long version) {
            store.put(id, new SampleTaskEntity(id, title, status, notes, version));
        }

        SampleTaskEntity get(Long id) {
            return store.get(id);
        }

        @Override
        protected String resolveResourceKey() {
            return RESOURCE_KEY;
        }

        @Override
        protected jakarta.persistence.EntityManager getEntityManager() {
            return null;
        }

        @Override
        public SampleTaskEntity findEntityById(Long id) {
            SampleTaskEntity entity = store.get(id);
            if (entity == null) {
                throw new jakarta.persistence.EntityNotFoundException("Not found: " + id);
            }
            return entity;
        }

        @Override
        protected SampleTaskEntity snapshotBeforeMutation(SampleTaskEntity entity) {
            return entity.copy();
        }

        @Override
        @SuppressWarnings("unchecked")
        public BaseCrudRepository<SampleTaskEntity, Long> getRepository() {
            return (BaseCrudRepository<SampleTaskEntity, Long>) Proxy.newProxyInstance(
                    BaseCrudRepository.class.getClassLoader(),
                    new Class<?>[]{BaseCrudRepository.class},
                    (proxy, method, args) -> {
                        if ("save".equals(method.getName()) && args != null && args.length == 1) {
                            SampleTaskEntity saved = ((SampleTaskEntity) args[0]).copy();
                            saved.version = saved.version + 1L;
                            store.put(saved.id, saved);
                            return saved;
                        }
                        if ("findById".equals(method.getName()) && args != null && args.length == 1) {
                            return Optional.ofNullable(store.get(args[0]));
                        }
                        if ("toString".equals(method.getName())) {
                            return "InMemorySampleTaskRepository";
                        }
                        if ("hashCode".equals(method.getName())) {
                            return System.identityHashCode(proxy);
                        }
                        if ("equals".equals(method.getName())) {
                            return args != null && args.length == 1 && proxy == args[0];
                        }
                        return null;
                    });
        }

        @Override
        protected ResourceMapper<SampleTaskEntity, SampleTaskResponseDTO, SampleTaskUpdateDTO, SampleTaskUpdateDTO, Long>
                getResourceMapper() {
            return new ResourceMapper<>() {
                @Override
                public SampleTaskResponseDTO toResponse(SampleTaskEntity entity) {
                    SampleTaskResponseDTO dto = new SampleTaskResponseDTO();
                    dto.id = entity.id;
                    dto.title = entity.title;
                    dto.status = entity.status;
                    dto.notes = entity.notes;
                    return dto;
                }

                @Override
                public SampleTaskEntity newEntity(SampleTaskUpdateDTO dto) {
                    return new SampleTaskEntity(null, "new", dto.status, dto.notes, 0L);
                }

                @Override
                public void applyUpdate(SampleTaskEntity entity, SampleTaskUpdateDTO dto) {
                    entity.status = dto.status;
                    entity.notes = dto.notes;
                }

                @Override
                public Long extractId(SampleTaskEntity entity) {
                    return entity.id;
                }
            };
        }

        @Override
        public List<Long> selectBulkIdentities(
                SampleTaskFilterDTO filter, Collection<Long> included, Collection<Long> excluded, int maxTargets) {
            if (included != null) {
                return included.stream().filter(store::containsKey).limit(maxTargets).toList();
            }
            return store.keySet().stream().limit(maxTargets).toList();
        }

        @Override
        protected JsonNode evaluateBulkDomainCommandCandidate(
                Long id, SampleTaskEntity candidate, JsonNode parameters) {
            ObjectNode plan = new ObjectMapper().createObjectNode();
            plan.put("reason", parameters.path("reason").asText("archived"));
            return plan;
        }

        @Override
        protected void executeBulkDomainCommandItem(
                Long id, SampleTaskEntity existing, JsonNode evaluatedPlan) {
            existing.status = "ARCHIVED";
            existing.notes = evaluatedPlan.path("reason").asText("archived");
        }

        @Override
        public BulkDomainResourceAdapter<Long, SampleTaskFilterDTO> bulkDomainAdapter(
                ObjectMapper mapper,
                Validator validator,
                ResourceVersionEtagService etags,
                Supplier<ResourceVersionScope> scope) {
            return new BulkDomainResourceAdapter<>() {
                @Override
                public SampleTaskFilterDTO readFilter(JsonNode normalizedFilter) {
                    return new SampleTaskFilterDTO();
                }

                @Override
                public List<Long> selectBulkIdentities(
                        SampleTaskFilterDTO filter, Collection<Long> included, Collection<Long> excluded, int maxTargets) {
                    return SampleTaskService.this.selectBulkIdentities(filter, included, excluded, maxTargets);
                }

                @Override
                public String currentVersion(Long id) {
                    SampleTaskEntity entity = findEntityById(id);
                    return etags.create(scope.get(), RESOURCE_KEY, id, entity.version);
                }

                @Override
                public Candidate evaluate(
                        Long id,
                        String expectedVersion,
                        List<BulkFieldChange> changes,
                        ResourceMutationContext context,
                        BulkEditableFields fields) {
                    SampleTaskEntity entity = findEntityById(id);
                    ResourceVersionScope currentScope = scope.get();
                    ResourceVersionPreconditions.requireMatch(
                            etags, expectedVersion, currentScope, RESOURCE_KEY, id, entity.version,
                            etags.isAcceptEdgeWeakenedStrongEtag());
                    ObjectNode current = mapper.createObjectNode();
                    current.put("status", entity.status);
                    if (entity.notes == null) {
                        current.putNull("notes");
                    } else {
                        current.put("notes", entity.notes);
                    }
                    ObjectNode plan = BulkFieldChanges.applyTo(
                            current, changes, fields.writableFields(context.bulkMode()),
                            fields.clearableFields(context.bulkMode()));
                    SampleTaskUpdateDTO dto = mapper.convertValue(plan, SampleTaskUpdateDTO.class);
                    var violations = validator.validate(dto);
                    if (!violations.isEmpty()) {
                        throw new jakarta.validation.ConstraintViolationException(violations);
                    }
                    String observed = etags.create(currentScope, RESOURCE_KEY, id, entity.version);
                    return new Candidate(observed, current, plan);
                }

                @Override
                public void update(
                        Long id, String expectedVersion, JsonNode candidate, ResourceMutationContext context) {
                    SampleTaskEntity entity = findEntityById(id).copy();
                    ResourceVersionScope currentScope = scope.get();
                    ResourceVersionPreconditions.requireMatch(
                            etags, expectedVersion, currentScope, RESOURCE_KEY, id, entity.version,
                            etags.isAcceptEdgeWeakenedStrongEtag());
                    entity.status = candidate.path("status").isNull() ? null : candidate.path("status").asText();
                    entity.notes = candidate.path("notes").isNull() ? null : candidate.path("notes").asText();
                    entity.version = entity.version + 1L;
                    store.put(id, entity);
                }
            };
        }

        @SuppressWarnings("unchecked")
        private static BaseCrudRepository<SampleTaskEntity, Long> inMemoryRepositoryProxy() {
            return (BaseCrudRepository<SampleTaskEntity, Long>) Proxy.newProxyInstance(
                    BaseCrudRepository.class.getClassLoader(),
                    new Class<?>[]{BaseCrudRepository.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> args != null && args.length == 1 && proxy == args[0];
                        case "toString" -> "EmptySampleTaskRepository";
                        default -> null;
                    });
        }
    }
}
