package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.autoconfig.BulkDataSourceIsolationAutoConfiguration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainExceptionTranslator;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.support.StaticMessageSource;
import org.springframework.core.annotation.Order;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

@Tag("unit")
class PraxisBulkI18nAndDiagnosticTranslatorTest {

    private static final Locale PT_BR = Locale.forLanguageTag("pt-BR");
    private static final BulkOperationContext CONTEXT = new BulkOperationContext(
            "workforce.records",
            "workforce.records.bulk.update",
            new CanonicalOperationRef("workforce", "workforce.records.bulk.update", "/records/bulk/update", "POST"),
            BulkMode.UNIFORM_UPDATE,
            ActionCollectionAtomicity.PER_ITEM,
            50,
            "default",
            "tester",
            "corr-1"
    );

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JacksonAutoConfiguration.class,
                    BulkDataSourceIsolationAutoConfiguration.class,
                    PraxisBulkAutoConfiguration.class
            ));

    @Test
    void localizesDiagnosticTranslatorMessagesInPortugueseAndEnglish() {
        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
        Locale previousDefault = Locale.getDefault();
        try {
            Locale.setDefault(Locale.US);
            LocaleContextHolder.setLocale(PT_BR);
            assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.stale()).message().message())
                    .isEqualTo("O registro mudou. Atualize a seleção e avalie novamente antes de confirmar.");
            assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.required()).message().message())
                    .contains("ETag").contains("obrigatória");
            assertThat(translator.translate(CONTEXT, new AccessDeniedException("denied")).message().message())
                    .contains("não está autorizado");
            assertThat(translator.translate(CONTEXT, new DataIntegrityViolationException("fk")).message().message())
                    .contains("integridade");
            assertThat(translator.translate(CONTEXT, new OptimisticLockingFailureException("ver")).message().message())
                    .contains("simultaneamente");
            assertThat(translator.translate(CONTEXT, new PessimisticLockingFailureException("lock")).message().message())
                    .contains("bloqueado");
            assertThat(translator.translate(CONTEXT, new QueryTimeoutException("timeout")).message().message())
                    .contains("tempo limite");
            assertThat(translator.translate(CONTEXT,
                    new BulkFieldChangeValidationException(
                            BulkFieldChangeValidationException.Reason.NOT_CLEARABLE, "notes", "not clearable", null))
                    .message().message())
                    .isEqualTo("O campo 'notes' não pode ser limpo nesta operação em lote.");

            LocaleContextHolder.setLocale(Locale.ENGLISH);
            assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.stale()).message().message())
                    .isEqualTo("Resource version changed before confirmation.");
            assertThat(translator.translate(CONTEXT, new AccessDeniedException("denied")).message().message())
                    .isEqualTo("Target is not authorized for this operation.");
            assertThat(translator.translate(CONTEXT,
                    new BulkFieldChangeValidationException(
                            BulkFieldChangeValidationException.Reason.NOT_CLEARABLE, "notes", "not clearable", null))
                    .message().message())
                    .isEqualTo("Field 'notes' cannot be cleared in this bulk operation.");
        } finally {
            LocaleContextHolder.resetLocaleContext();
            Locale.setDefault(previousDefault);
        }
    }

    @Test
    void respectsConfiguredDefaultLocaleWithoutFallingBackToJvmSystemLocale() {
        Locale previousDefault = Locale.getDefault();
        try {
            Locale.setDefault(Locale.US);
            LocaleContextHolder.resetLocaleContext();
            runner.withPropertyValues(
                            "praxis.bulk.store=memory",
                            "praxis.bulk.i18n.default-locale=pt-BR"
                    )
                    .run(context -> {
                        BulkDiagnosticTranslator translator = context.getBean(BulkDiagnosticTranslator.class);
                        assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.stale())
                                .message().message())
                                .isEqualTo("O registro mudou. Atualize a seleção e avalie novamente antes de confirmar.");
                    });
        } finally {
            LocaleContextHolder.resetLocaleContext();
            Locale.setDefault(previousDefault);
        }
    }

    @Test
    void localizesProposalAndExecutionSummariesNativelyAndSupportsOrderedDomainTranslators() {
        ObjectMapper mapper = new ObjectMapper();
        InMemoryBulkStore store = new InMemoryBulkStore();
        PraxisBulkProperties props = new PraxisBulkProperties();
        BulkMessageResolver resolver = new BulkMessageResolver(
                BulkMessageResolver.createDefaultMessageSource(), null, Locale.ENGLISH);
        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator(resolver, List.of());
        SpringSyncBulkExecutor executor = new SpringSyncBulkExecutor(
                new NoOpTxManager(), store, store, new BulkAuthorizationGuard() {}, translator, props, true, resolver);

        BulkEditableFields editable = compileEditable(mapper);
        BulkDomainResourceAdapter<Long, Object> failingAdapter = new BulkDomainResourceAdapter<>() {
            @Override public Object readFilter(JsonNode filter) { return filter; }
            @Override public List<Long> selectBulkIdentities(Object f, Collection<Long> inc, Collection<Long> exc, int max) {
                return inc == null ? List.of() : List.copyOf(inc);
            }
            @Override public String currentVersion(Long id) { return "v1"; }
            @Override public Candidate evaluate(Long id, String expected, List<BulkFieldChange> changes,
                                                ResourceMutationContext ctx, BulkEditableFields fields) {
                if (id == 2L || id == 3L) {
                    throw ResourceVersionPreconditionException.stale();
                }
                return new Candidate("v1", mapper.createObjectNode(), mapper.createObjectNode());
            }
            @Override public void update(Long id, String expected, JsonNode candidate, ResourceMutationContext ctx) {
                throw new IllegalStateException("unexpected");
            }
        };

        BulkResourceBinding<Long, Object> binding = new BulkResourceBinding<>(
                "workforce.records", failingAdapter, BulkIdentityCodecs.longs(), editable, Map.of(), Map.of());
        DefaultBulkOperationEngine engine = new DefaultBulkOperationEngine(
                store, store, key -> Optional.of(binding),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "tester"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                translator,
                List.of(executor),
                new NoOpTxManager(),
                props,
                mapper,
                null,
                BulkMetricsRecorder.NOOP,
                resolver
        );

        try {
            LocaleContextHolder.setLocale(PT_BR);

            BulkProposal empty = engine.evaluateUniform(CONTEXT, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.QUERY, null, mapper.createObjectNode(), List.of()),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            assertThat(empty.status()).isEqualTo(BulkProposalStatus.BLOCKED);
            assertThat(empty.diagnostics().getFirst().message())
                    .isEqualTo("A seleção não correspondeu a nenhum registro.");

            BulkProposal singleBlocked = engine.evaluateUniform(CONTEXT, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("2", "v1")), null, null),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            assertThat(singleBlocked.diagnostics().getFirst().message())
                    .isEqualTo("1 de 1 registro selecionado falhou na avaliação.");

            BulkProposal oneOfTwo = engine.evaluateUniform(CONTEXT, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                            List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            assertThat(oneOfTwo.diagnostics().getFirst().message())
                    .isEqualTo("1 de 2 registros selecionados falhou na avaliação.");

            BulkProposal twoOfThree = engine.evaluateUniform(CONTEXT, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                            List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1"), new BulkTarget<>("3", "v1")),
                            null, null),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            assertThat(twoOfThree.diagnostics().getFirst().message())
                    .isEqualTo("2 de 3 registros selecionados falharam na avaliação.");

            // Atomic rollback message localization
            BulkOperationContext atomicContext = new BulkOperationContext(
                    "workforce.records",
                    "workforce.records.bulk.update",
                    CONTEXT.operationRef(),
                    BulkMode.UNIFORM_UPDATE,
                    ActionCollectionAtomicity.ATOMIC,
                    50,
                    "default",
                    "tester",
                    "corr-atomic"
            );
            BulkResourceBinding<Long, Object> atomicBinding = new BulkResourceBinding<>(
                    "workforce.records",
                    new BulkDomainResourceAdapter<>() {
                        @Override public Object readFilter(JsonNode filter) { return filter; }
                        @Override public List<Long> selectBulkIdentities(Object f, Collection<Long> inc, Collection<Long> exc, int max) {
                            return List.copyOf(inc);
                        }
                        @Override public String currentVersion(Long id) { return "v1"; }
                        @Override public Candidate evaluate(Long id, String expected, List<BulkFieldChange> changes,
                                                            ResourceMutationContext ctx, BulkEditableFields fields) {
                            return new Candidate("v1", mapper.createObjectNode(), mapper.createObjectNode());
                        }
                        @Override public void update(Long id, String expected, JsonNode candidate, ResourceMutationContext ctx) {
                            if (id == 2L) {
                                throw ResourceVersionPreconditionException.stale();
                            }
                        }
                    },
                    BulkIdentityCodecs.longs(),
                    editable,
                    Map.of(),
                    Map.of()
            );
            DefaultBulkOperationEngine atomicEngine = new DefaultBulkOperationEngine(
                    store, store, key -> Optional.of(atomicBinding),
                    new BulkTenantScopeResolver() {
                        @Override public String currentTenantScope() { return "default"; }
                        @Override public String currentActor() { return "tester"; }
                    },
                    new BulkAuthorizationGuard() {},
                    new DefaultBulkIntentRedactor(mapper),
                    translator,
                    List.of(executor),
                    new NoOpTxManager(),
                    props,
                    mapper,
                    null,
                    BulkMetricsRecorder.NOOP,
                    resolver
            );
            BulkProposal atomicProposal = atomicEngine.evaluateUniform(atomicContext, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                            List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            BulkExecution atomicExec = atomicEngine.confirm(
                    atomicContext, new BulkConfirmationRequest(atomicProposal.proposalId()), "atomic-i18n-1");
            assertThat(atomicExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
            var items = store.findExecutionItems("default", "workforce.records", UUID.fromString(atomicExec.executionId()), 10, null);
            assertThat(items.content().getFirst().diagnostics().getFirst().message())
                    .isEqualTo("Alteração revertida porque outro item do lote atômico falhou.");

            LocaleContextHolder.setLocale(Locale.ENGLISH);
            BulkProposal emptyEn = engine.evaluateUniform(CONTEXT, new BulkUniformEvaluationRequest<>(
                    BulkExecutionMode.SYNC,
                    new BulkSelection<>(BulkSelectionMode.QUERY, null, mapper.createObjectNode(), List.of()),
                    List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))));
            assertThat(emptyEn.diagnostics().getFirst().message()).isEqualTo("Selection matched no targets.");
        } finally {
            LocaleContextHolder.resetLocaleContext();
        }
    }

    @Test
    void supportsOrderedDomainTranslatorsAndHostMessageSourceOverrides() {
        runner.withUserConfiguration(CustomTranslatorAndMessageConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    BulkDiagnosticTranslator translator = context.getBean(BulkDiagnosticTranslator.class);
                    try {
                        LocaleContextHolder.setLocale(PT_BR);
                        // Custom @Order(1) returns null -> delegates to @Order(2)
                        var custom = translator.translate(CONTEXT, new CustomDomainException("boom"));
                        assertThat(custom.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
                        assertThat(custom.message().code()).isEqualTo("CUSTOM_DOMAIN_CODE");
                        assertThat(custom.message().message()).isEqualTo("Erro de domínio customizado.");

                        // Host messageSource overrides one key while preserving starter catalog fallback
                        assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.stale())
                                .message().message())
                                .isEqualTo("Versão sobrescrita pelo host.");
                        assertThat(translator.translate(CONTEXT, new AccessDeniedException("denied"))
                                .message().message())
                                .isEqualTo("O registro não está autorizado para esta operação.");
                    } finally {
                        LocaleContextHolder.resetLocaleContext();
                    }
                });
    }

    private static BulkEditableFields compileEditable(ObjectMapper mapper) {
        var schema = mapper.createObjectNode();
        schema.put("type", "object");
        schema.putObject("properties").putObject("status").put("type", "string");
        return BulkEditableFields.compile(
                mapper,
                mapper.constructType(SampleDto.class),
                schema,
                io.swagger.v3.oas.models.SpecVersion.V30,
                java.util.Set.of()
        );
    }

    static class SampleDto {
        @org.praxisplatform.uischema.annotation.BulkEditable(
                modes = {BulkMode.UNIFORM_UPDATE, BulkMode.PER_ITEM_UPDATE})
        public String status;
    }

    static final class CustomDomainException extends RuntimeException {
        CustomDomainException(String message) { super(message); }
    }

    @Test
    void ignoresHostMessageSourceEchoWhenUseCodeAsDefaultMessageIsEnabled() {
        runner.withUserConfiguration(UseCodeAsDefaultHostMessageConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    BulkDiagnosticTranslator translator = context.getBean(BulkDiagnosticTranslator.class);
                    try {
                        LocaleContextHolder.setLocale(PT_BR);
                        // Overridden key uses host message
                        assertThat(translator.translate(CONTEXT, ResourceVersionPreconditionException.stale())
                                .message().message())
                                .isEqualTo("Versão customizada com fallback de código.");
                        // Unoverridden keys return code from host -> must fall back to starter pt_BR bundle
                        assertThat(translator.translate(CONTEXT, new AccessDeniedException("denied"))
                                .message().message())
                                .isEqualTo("O registro não está autorizado para esta operação.");
                        assertThat(translator.translate(CONTEXT, new DataIntegrityViolationException("fk"))
                                .message().message())
                                .isEqualTo("A alteração violou uma restrição de integridade dos dados.");
                    } finally {
                        LocaleContextHolder.resetLocaleContext();
                    }
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class UseCodeAsDefaultHostMessageConfig {
        @Bean("messageSource")
        MessageSource hostMessageSourceWithUseCodeAsDefault() {
            StaticMessageSource source = new StaticMessageSource();
            source.setUseCodeAsDefaultMessage(true);
            source.addMessage(
                    "praxis.bulk.error.version.conflict",
                    PT_BR,
                    "Versão customizada com fallback de código.");
            return source;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomTranslatorAndMessageConfig {
        @Bean("messageSource")
        MessageSource hostMessageSource() {
            StaticMessageSource source = new StaticMessageSource();
            source.addMessage("praxis.bulk.error.version.conflict", PT_BR, "Versão sobrescrita pelo host.");
            return source;
        }

        @Bean
        @Order(1)
        BulkDomainExceptionTranslator passThroughTranslator() {
            return (ctx, error) -> null;
        }

        @Bean
        @Order(2)
        BulkDomainExceptionTranslator customTranslator() {
            return (ctx, error) -> error instanceof CustomDomainException
                    ? new BulkDiagnosticTranslator.TranslatedFailure(
                            BulkItemStatus.INVALID,
                            new ResourceCommandMessage(
                                    ResourceCommandErrorCategory.VALIDATION,
                                    "CUSTOM_DOMAIN_CODE",
                                    "Erro de domínio customizado.",
                                    null,
                                    Map.of()))
                    : null;
        }
    }

    private static final class NoOpTxManager extends AbstractPlatformTransactionManager {
        @Override protected Object doGetTransaction() { return new Object(); }
        @Override protected void doBegin(Object transaction, TransactionDefinition definition) {}
        @Override protected void doCommit(DefaultTransactionStatus status) {}
        @Override protected void doRollback(DefaultTransactionStatus status) {}
    }
}
