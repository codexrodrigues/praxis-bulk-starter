package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.autoconfig.BulkDataSourceIsolationAutoConfiguration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainExceptionTranslator;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.bulk.web.BulkExceptionHandler;
import org.praxisplatform.rules.contract.DecisionStage;
import org.praxisplatform.rules.contract.RuleDecision;
import org.praxisplatform.rules.violation.PraxisRuleViolationException;
import org.praxisplatform.rules.violation.SlotViolationDetail;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.rest.response.CustomProblemDetail;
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
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.server.ResponseStatusException;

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

    @Test
    void supportsFixedAndRequestLocaleModesViaPropertiesAndResolver() {
        try {
            // 1. Default REQUEST mode follows LocaleContextHolder and falls back to defaultLocale
            runner.withPropertyValues(
                            "praxis.bulk.store=memory",
                            "praxis.bulk.i18n.default-locale=pt-BR"
                    )
                    .run(context -> {
                        BulkMessageResolver resolver = context.getBean(BulkMessageResolver.class);
                        assertThat(resolver.localeMode()).isEqualTo(BulkMessageResolver.LocaleMode.REQUEST);

                        LocaleContextHolder.resetLocaleContext();
                        assertThat(resolver.resolve("praxis.bulk.error.version.conflict", "fallback"))
                                .isEqualTo("O registro mudou. Atualize a seleção e avalie novamente antes de confirmar.");

                        LocaleContextHolder.setLocale(Locale.ENGLISH);
                        assertThat(resolver.resolve("praxis.bulk.error.version.conflict", "fallback"))
                                .isEqualTo("Resource version changed before confirmation.");
                    });

            // 2. FIXED mode ignores LocaleContextHolder and always resolves in defaultLocale
            runner.withPropertyValues(
                            "praxis.bulk.store=memory",
                            "praxis.bulk.i18n.default-locale=pt-BR",
                            "praxis.bulk.i18n.locale-mode=FIXED"
                    )
                    .run(context -> {
                        BulkMessageResolver resolver = context.getBean(BulkMessageResolver.class);
                        assertThat(resolver.localeMode()).isEqualTo(BulkMessageResolver.LocaleMode.FIXED);

                        LocaleContextHolder.setLocale(Locale.ENGLISH);
                        assertThat(resolver.resolveLocale()).isEqualTo(PT_BR);
                        assertThat(resolver.resolve("praxis.bulk.error.version.conflict", "fallback"))
                                .isEqualTo("O registro mudou. Atualize a seleção e avalie novamente antes de confirmar.");
                    });
        } finally {
            LocaleContextHolder.resetLocaleContext();
        }
    }

    @Test
    void enforcesKeySetParityAcrossAllFourMessageBundles() throws IOException {
        List<String> bundles = List.of(
                "messages/praxis-bulk.properties",
                "messages/praxis-bulk_en.properties",
                "messages/praxis-bulk_pt.properties",
                "messages/praxis-bulk_pt_BR.properties"
        );
        Properties baseline = loadBundle(bundles.getFirst());
        Set<String> expectedKeys = baseline.stringPropertyNames();
        assertThat(expectedKeys).contains(
                "praxis.bulk.execution.lease.expired",
                "praxis.bulk.execution.lease.lost",
                "praxis.bulk.protocol.unexpected",
                "praxis.bulk.protocol.unavailable",
                "praxis.bulk.protocol.forbidden",
                "praxis.bulk.protocol.proposal.not.found"
        );
        for (String bundle : bundles) {
            Properties props = loadBundle(bundle);
            assertThat(props.stringPropertyNames())
                    .as("Key-set parity for %s", bundle)
                    .containsExactlyInAnyOrderElementsOf(expectedKeys);
            for (String key : expectedKeys) {
                assertThat(props.getProperty(key))
                        .as("Non-blank value for %s in %s", key, bundle)
                        .isNotBlank();
            }
        }
    }

    @Test
    void sanitizesNon503FiveXxBulkExecutionExceptionsFailClosedWhilePreserving503FourXxAndRuleViolations() {
        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
        try {
            LocaleContextHolder.setLocale(PT_BR);

            for (HttpStatus status : List.of(
                    HttpStatus.INTERNAL_SERVER_ERROR,
                    HttpStatus.BAD_GATEWAY,
                    HttpStatus.GATEWAY_TIMEOUT
            )) {
                BulkExecutionException secretEx = new BulkExecutionException(
                        status,
                        "INTERNAL_DB_LEAK",
                        "jdbc:postgresql://secret-host/db password=supersecret",
                        "record:42",
                        Map.of("sql", "SELECT * FROM secrets"),
                        null);
                var translated = translator.translate(CONTEXT, secretEx);
                assertThat(translated.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
                assertThat(translated.message().category()).isEqualTo(ResourceCommandErrorCategory.UNEXPECTED_SANITIZED);
                assertThat(translated.message().code()).isEqualTo("BULK_UNEXPECTED_ERROR");
                assertThat(translated.message().message())
                        .isEqualTo("Ocorreu uma falha inesperada ao processar este item.")
                        .doesNotContain("secret-host", "supersecret", "INTERNAL_DB_LEAK");
                assertThat(translated.message().target()).isNull();
                assertThat(translated.message().metadata()).isEmpty();
            }

            // 503 remains UNAVAILABLE and preserves its errorCode with sanitized message
            var unavailable = translator.translate(CONTEXT, new BulkExecutionException(
                    HttpStatus.SERVICE_UNAVAILABLE, "BULK_UPSTREAM_DOWN", "internal stack"));
            assertThat(unavailable.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
            assertThat(unavailable.message().category()).isEqualTo(ResourceCommandErrorCategory.UNAVAILABLE);
            assertThat(unavailable.message().code()).isEqualTo("BULK_UPSTREAM_DOWN");
            assertThat(unavailable.message().message())
                    .isEqualTo("Um serviço necessário para processar este registro está indisponível.")
                    .doesNotContain("internal stack");

            // 4xx BulkExecutionException preserves specific code & message
            var conflict409 = translator.translate(CONTEXT,
                    BulkExecutionException.conflict("CUSTOM_CONFLICT", "Regra de conflito específica."));
            assertThat(conflict409.itemStatus()).isEqualTo(BulkItemStatus.CONFLICT);
            assertThat(conflict409.message().code()).isEqualTo("CUSTOM_CONFLICT");
            assertThat(conflict409.message().message()).isEqualTo("Regra de conflito específica.");

            // ResponseStatusException preserves specific 4xx handling
            var responseStatus = translator.translate(CONTEXT,
                    new ResponseStatusException(HttpStatus.NOT_FOUND, "Registro específico ausente."));
            assertThat(responseStatus.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
            assertThat(responseStatus.message().category()).isEqualTo(ResourceCommandErrorCategory.NOT_FOUND);
            assertThat(responseStatus.message().message()).isEqualTo("Registro específico ausente.");

            // ResponseStatusException 5xx != 503 sanitizes fail-closed
            for (HttpStatus status : List.of(
                    HttpStatus.INTERNAL_SERVER_ERROR,
                    HttpStatus.BAD_GATEWAY,
                    HttpStatus.GATEWAY_TIMEOUT
            )) {
                var status5xx = translator.translate(CONTEXT,
                        new ResponseStatusException(status, "secret internal reason db.internal"));
                assertThat(status5xx.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
                assertThat(status5xx.message().category()).isEqualTo(ResourceCommandErrorCategory.UNEXPECTED_SANITIZED);
                assertThat(status5xx.message().code()).isEqualTo("BULK_UNEXPECTED_ERROR");
                assertThat(status5xx.message().message())
                        .isEqualTo("Ocorreu uma falha inesperada ao processar este item.")
                        .doesNotContain("secret internal reason", "db.internal");
                assertThat(status5xx.message().target()).isNull();
                assertThat(status5xx.message().metadata()).isEmpty();
            }

            // PraxisRuleViolationException preserves specific rule message
            var ruleViolation = translator.translate(CONTEXT, new PraxisRuleViolationException(List.of(
                    new SlotViolationDetail(
                            "CUSTOM_RULE_CODE", "s1", "b1", null, DecisionStage.DOMAIN_DECISION,
                            RuleDecision.DENY, "salary", "Salário excede o teto permitido.", null))));
            assertThat(ruleViolation.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
            assertThat(ruleViolation.message().code()).isEqualTo("CUSTOM_RULE_CODE");
            assertThat(ruleViolation.message().message()).isEqualTo("Salário excede o teto permitido.");
        } finally {
            LocaleContextHolder.resetLocaleContext();
        }
    }

    @Test
    void localizesLeaseExpiredAndLeaseLostAcrossStoresAndExecutor() {
        BulkMessageResolver ptBrResolver = new BulkMessageResolver(
                BulkMessageResolver.createDefaultMessageSource(), null, PT_BR, BulkMessageResolver.LocaleMode.FIXED);
        BulkMessageResolver enResolver = new BulkMessageResolver(
                BulkMessageResolver.createDefaultMessageSource(), null, Locale.ENGLISH, BulkMessageResolver.LocaleMode.FIXED);

        // 1. InMemoryBulkStore BULK_LEASE_EXPIRED
        Instant t0 = Instant.parse("2026-10-01T10:00:00Z");
        InMemoryBulkStore memoryStore = new InMemoryBulkStore(ptBrResolver);
        UUID memProposalId = saveSampleProposal(memoryStore, t0);
        var reservedMem = (org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved)
                memoryStore.reserveConfirmation(
                        "default", "workforce.records", "workforce.records.bulk.update",
                        memProposalId, "lease-exp-mem", "tester", "corr-1", "worker-1",
                        t0.plusSeconds(5), 4, 12, t0);
        assertThat(memoryStore.reconcileExpiredLeases(t0.plusSeconds(10), t0.plusSeconds(10), 10)).isEqualTo(1);
        StoredBulkExecution reconciledMem = memoryStore.findExecution(
                "default", "workforce.records", reservedMem.execution().executionId()).orElseThrow();
        assertThat(reconciledMem.diagnostics()).singleElement().satisfies(msg -> {
            assertThat(msg.code()).isEqualTo("BULK_LEASE_EXPIRED");
            assertThat(msg.message())
                    .isEqualTo("O lease do worker de execução expirou antes da conclusão; reconciliação necessária.");
        });

        // 2. JdbcBulkStore BULK_LEASE_EXPIRED (EN)
        String jdbcUrl = "jdbc:h2:mem:lease_expired_i18n;DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        DriverManagerDataSource ds = new DriverManagerDataSource(jdbcUrl, "sa", "");
        Flyway.configure()
                .dataSource(ds)
                .locations("classpath:db/bulk/migration/h2")
                .load()
                .migrate();
        JdbcBulkStore jdbcStore = new JdbcBulkStore(
                new NamedParameterJdbcTemplate(ds),
                new DataSourceTransactionManager(ds),
                new BulkSqlDialect(BulkSqlDialect.Vendor.H2, null),
                new ObjectMapper(),
                enResolver);
        UUID jdbcProposalId = saveSampleProposal(jdbcStore, t0);
        var reservedJdbc = (org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved)
                jdbcStore.reserveConfirmation(
                        "default", "workforce.records", "workforce.records.bulk.update",
                        jdbcProposalId, "lease-exp-jdbc", "tester", "corr-2", "worker-1",
                        t0.plusSeconds(5), 4, 12, t0);
        assertThat(jdbcStore.reconcileExpiredLeases(t0.plusSeconds(10), t0.plusSeconds(10), 10)).isEqualTo(1);
        StoredBulkExecution reconciledJdbc = jdbcStore.findExecution(
                "default", "workforce.records", reservedJdbc.execution().executionId()).orElseThrow();
        assertThat(reconciledJdbc.diagnostics()).singleElement().satisfies(msg -> {
            assertThat(msg.code()).isEqualTo("BULK_LEASE_EXPIRED");
            assertThat(msg.message())
                    .isEqualTo("Execution worker lease expired before completion; reconciliation required.");
        });

        // 3. SpringSyncBulkExecutor BULK_LEASE_LOST (PT-BR)
        PraxisBulkProperties props = new PraxisBulkProperties();
        ObjectMapper mapper = new ObjectMapper();
        BulkResourceBinding<Long, Object> binding = new BulkResourceBinding<>(
                "workforce.records",
                new BulkDomainResourceAdapter<>() {
                    @Override public Object readFilter(JsonNode filter) { return filter; }
                    @Override public List<Long> selectBulkIdentities(Object f, Collection<Long> inc, Collection<Long> exc, int max) {
                        return List.of();
                    }
                    @Override public String currentVersion(Long id) { return "v1"; }
                    @Override public Candidate evaluate(Long id, String expected, List<BulkFieldChange> changes,
                                                        ResourceMutationContext ctx, BulkEditableFields fields) {
                        return new Candidate("v1", mapper.createObjectNode(), mapper.createObjectNode());
                    }
                    @Override public void update(Long id, String expected, JsonNode candidate, ResourceMutationContext ctx) {}
                },
                BulkIdentityCodecs.longs(),
                compileEditable(mapper),
                Map.of(),
                Map.of()
        );
        InMemoryBulkStore leaseLostProposals = new InMemoryBulkStore(ptBrResolver);
        UUID lostPropId = saveSampleProposal(leaseLostProposals, t0);
        StoredBulkProposal storedLostProp = leaseLostProposals.findProposal(
                "default", "workforce.records", lostPropId).orElseThrow();
        StoredBulkExecution storedLostExec = new StoredBulkExecution(
                UUID.randomUUID(),
                lostPropId,
                "default",
                "workforce.records",
                "workforce.records.bulk.update",
                CONTEXT.operationRef(),
                "lease-lost-key",
                BulkMode.UNIFORM_UPDATE,
                BulkExecutionMode.SYNC,
                ActionCollectionAtomicity.ATOMIC,
                BulkExecutionStatus.RUNNING,
                "tester",
                "corr-lost",
                "worker-1",
                t0.plusSeconds(60),
                null,
                new BulkExecutionTotals(1, 1, 0, 0, 0, 0, 0, 0, 0),
                List.of(),
                t0,
                t0,
                null,
                "tester"
        );
        AtomicBoolean leaseRenewCalled = new AtomicBoolean(false);
        BulkExecutionStore lostStore = new BulkExecutionStore() {
            @Override public ConfirmReservation reserveConfirmation(
                    String ts, String rk, String op, UUID pid, String ik, String act, String cid,
                    String oid, Instant lea, int mpt, int mg, Instant n) {
                throw new UnsupportedOperationException();
            }
            @Override public long countActiveExecutions(String tenantScope) { return 0; }
            @Override public void recordItemResult(UUID executionId, org.praxisplatform.bulk.model.StoredBulkExecutionItem item) {}
            @Override public void appendItemResults(UUID executionId, List<org.praxisplatform.bulk.model.StoredBulkExecutionItem> items) {}
            @Override public boolean updateExecution(UUID eid, BulkExecutionStatus s, BulkExecutionTotals t,
                                                     List<ResourceCommandMessage> d, Long bid, Instant lea, Instant ua, Instant ta) {
                return false;
            }
            @Override public boolean syncReconciliationTotals(UUID eid, BulkExecutionTotals t, Instant ua) { return false; }
            @Override public Optional<StoredBulkExecution> findExecution(String ts, String rk, UUID eid) {
                return Optional.empty();
            }
            @Override public boolean isCancelRequested(UUID executionId) { return false; }
            @Override public org.praxisplatform.uischema.dto.CursorPage<org.praxisplatform.bulk.model.StoredBulkExecutionItem> findExecutionItems(
                    String ts, String rk, UUID eid, int size, Integer after) {
                throw new UnsupportedOperationException();
            }
            @Override public boolean markCancelRequested(String ts, String rk, UUID eid, Instant n) { return false; }
            @Override public boolean renewLease(UUID executionId, String ownerInstanceId, Instant leaseExpiresAt, Instant updatedAt) {
                leaseRenewCalled.set(true);
                return false;
            }
            @Override public int reconcileExpiredLeases(Instant lc, Instant n, int l) { return 0; }
            @Override public int purgeTerminated(Instant tc, int l) { return 0; }
            @Override public int purgeStaleReconciliations(Instant rc, int l) { return 0; }
        };
        SpringSyncBulkExecutor executor = new SpringSyncBulkExecutor(
                new NoOpTxManager(),
                leaseLostProposals,
                lostStore,
                new BulkAuthorizationGuard() {},
                new DefaultBulkDiagnosticTranslator(ptBrResolver, List.of()),
                props,
                false,
                ptBrResolver
        );
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> executor.execute(CONTEXT, binding, storedLostProp, storedLostExec))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    BulkExecutionException bulkEx = (BulkExecutionException) ex;
                    assertThat(bulkEx.errorCode()).isEqualTo("BULK_LEASE_LOST");
                    assertThat(bulkEx.getMessage())
                            .isEqualTo("A execução em lote perdeu o lease ativo de propriedade.");
                });
        assertThat(leaseRenewCalled).isTrue();
    }

    @Test
    void bulkExceptionHandlerLocalizesCanonicalCodesAndSanitizes5xxFailClosed() {
        BulkMessageResolver resolver = new BulkMessageResolver(
                BulkMessageResolver.createDefaultMessageSource(), null, Locale.ENGLISH, BulkMessageResolver.LocaleMode.REQUEST);
        BulkExceptionHandler handler = new BulkExceptionHandler(resolver);
        MockHttpServletRequest http = new MockHttpServletRequest("POST", "/api/workforce/records/bulk/confirm");
        http.addHeader("X-Correlation-ID", "corr-handler-1");
        ServletWebRequest req = new ServletWebRequest(http);

        try {
            // 1. Starter-originated exceptions carrying messageKey localize in PT-BR (including four-eyes & parameterized)
            LocaleContextHolder.setLocale(PT_BR);
            var notFoundRes = handler.handleBulkExecutionException(
                    BulkExecutionException.notFound("BULK_PROPOSAL_NOT_FOUND", "Bulk proposal not found.")
                            .withMessageKey("praxis.bulk.protocol.proposal.not.found"),
                    req);
            assertThat(notFoundRes.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            CustomProblemDetail notFoundProblem = notFoundRes.getBody().getErrors().getFirst();
            assertThat(notFoundProblem.getCode()).isEqualTo("BULK_PROPOSAL_NOT_FOUND");
            assertThat(notFoundProblem.getDetail()).isEqualTo("Proposta em lote não encontrada para este escopo.");
            assertThat(notFoundRes.getBody().getMessage()).isEqualTo("Proposta em lote não encontrada para este escopo.");

            var fourEyesRes = handler.handleBulkExecutionException(
                    BulkExecutionException.forbidden(
                                    "Four-eyes approval requires a confirming actor different from the proposal creator.")
                            .withMessageKey("praxis.bulk.protocol.forbidden.four.eyes"),
                    req);
            assertThat(fourEyesRes.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
            assertThat(fourEyesRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("A aprovação em quatro olhos exige um aprovador diferente do criador da proposta.");

            var limitRes = handler.handleBulkExecutionException(
                    BulkExecutionException.invalid("BULK_TARGET_LIMIT_EXCEEDED", "Requested targets exceed maximum limit of 50.")
                            .withMessageKey("praxis.bulk.protocol.target.limit.exceeded.max", 50),
                    req);
            assertThat(limitRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("A quantidade de alvos solicitados excede o limite máximo de 50.");

            var fieldRes = handler.handleBulkExecutionException(
                    BulkExecutionException.invalid("BULK_FIELD_NOT_EDITABLE", "Field 'salary' is not editable in mode UNIFORM_UPDATE.")
                            .withMessageKey("praxis.bulk.protocol.field.not.editable.named", "salary", "UNIFORM_UPDATE"),
                    req);
            assertThat(fieldRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("O campo 'salary' não é editável no modo UNIFORM_UPDATE.");

            // Blank message on canonical BULK_* code without messageKey falls back to PROTOCOL_MESSAGE_KEYS
            var blankNotFoundRes = handler.handleBulkExecutionException(
                    BulkExecutionException.notFound("BULK_PROPOSAL_NOT_FOUND", ""),
                    req);
            assertThat(blankNotFoundRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("Proposta em lote não encontrada para este escopo.");

            // 2. Explicit 4xx host/domain messages without messageKey are preserved verbatim (never clobbered)
            var hostForbiddenRes = handler.handleBulkExecutionException(
                    BulkExecutionException.forbidden("Apenas gestores de departamento podem aprovar."),
                    req);
            assertThat(hostForbiddenRes.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
            assertThat(hostForbiddenRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("Apenas gestores de departamento podem aprovar.");

            var hostTargetInvalidRes = handler.handleBulkExecutionException(
                    BulkExecutionException.invalid("BULK_TARGET_INVALID", "Documento inválido."),
                    req);
            assertThat(hostTargetInvalidRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("Documento inválido.");

            // 3. EN localization via messageKey
            LocaleContextHolder.setLocale(Locale.ENGLISH);
            var forbiddenRes = handler.handleBulkExecutionException(
                    BulkExecutionException.forbidden("Not authorized")
                            .withMessageKey("praxis.bulk.protocol.forbidden"),
                    req);
            assertThat(forbiddenRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("Not authorized to perform this bulk operation.");

            // 4. BULK_RULE_VIOLATION and custom non-BULK_* codes preserve their domain messages
            var ruleRes = handler.handleBulkExecutionException(
                    new BulkExecutionException(HttpStatus.UNPROCESSABLE_ENTITY, "BULK_RULE_VIOLATION", "Regra específica"),
                    req);
            assertThat(ruleRes.getBody().getErrors().getFirst().getDetail()).isEqualTo("Regra específica");

            var customRes = handler.handleBulkExecutionException(
                    new BulkExecutionException(HttpStatus.CONFLICT, "DOMAIN_SELECTION", "Mensagem de domínio"),
                    req);
            assertThat(customRes.getBody().getErrors().getFirst().getDetail()).isEqualTo("Mensagem de domínio");

            // 5. 503 (both canonical and custom errorCode) sanitizes fail-closed: target=null, omits metadata, localizes message
            LocaleContextHolder.setLocale(PT_BR);
            var unavailableRes = handler.handleBulkExecutionException(
                    BulkExecutionException.unavailable("Internal service detail"),
                    req);
            assertThat(unavailableRes.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(unavailableRes.getBody().getErrors().getFirst().getCode()).isEqualTo("BULK_UNAVAILABLE");
            assertThat(unavailableRes.getBody().getErrors().getFirst().getDetail())
                    .isEqualTo("O serviço de execução em lote está indisponível.")
                    .doesNotContain("Internal service detail");

            var custom503Res = handler.handleBulkExecutionException(
                    new BulkExecutionException(
                            HttpStatus.SERVICE_UNAVAILABLE,
                            "UPSTREAM_AUTHZ_DOWN",
                            "internal host detail",
                            "target:7",
                            Map.of("host", "db.internal"),
                            null),
                    req);
            assertThat(custom503Res.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            CustomProblemDetail problem503 = custom503Res.getBody().getErrors().getFirst();
            assertThat(problem503.getCode()).isEqualTo("UPSTREAM_AUTHZ_DOWN");
            assertThat(problem503.getTarget()).isNull();
            assertThat(problem503.getDetail())
                    .isEqualTo("O serviço de execução em lote está indisponível.")
                    .doesNotContain("internal host detail", "db.internal");
            assertThat(problem503.getProperties())
                    .containsEntry("correlationId", "corr-handler-1")
                    .doesNotContainKey("host");

            // 6. 5xx != 503 sanitizes fail-closed: forces code, type, target=null, omits metadata, localizes message
            var serverErrRes = handler.handleBulkExecutionException(
                    new BulkExecutionException(
                            HttpStatus.INTERNAL_SERVER_ERROR,
                            "INTERNAL_SQL_STATE",
                            "ERROR: relation secret_table does not exist",
                            "target:99",
                            Map.of("sqlState", "42P01", "internalHost", "db.internal"),
                            null),
                    req);
            assertThat(serverErrRes.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
            CustomProblemDetail problem500 = serverErrRes.getBody().getErrors().getFirst();
            assertThat(problem500.getCode()).isEqualTo("BULK_UNEXPECTED_ERROR");
            assertThat(problem500.getType().toString())
                    .isEqualTo("https://praxisplatform.org/probs/bulk/bulk_unexpected_error");
            assertThat(problem500.getTarget()).isNull();
            assertThat(problem500.getDetail())
                    .isEqualTo("Ocorreu um erro inesperado ao processar a requisição em lote.")
                    .doesNotContain("secret_table", "INTERNAL_SQL_STATE");
            assertThat(serverErrRes.getBody().getMessage())
                    .isEqualTo("Ocorreu um erro inesperado ao processar a requisição em lote.");
            assertThat(problem500.getProperties())
                    .containsEntry("correlationId", "corr-handler-1")
                    .doesNotContainKeys("sqlState", "internalHost");
        } finally {
            LocaleContextHolder.resetLocaleContext();
        }
    }

    private static UUID saveSampleProposal(org.praxisplatform.bulk.spi.BulkProposalStore store, Instant now) {
        UUID proposalId = UUID.randomUUID();
        ObjectMapper mapper = new ObjectMapper();
        store.saveProposal(
                new StoredBulkProposal(
                        proposalId,
                        "default",
                        "workforce.records",
                        "workforce.records.bulk.update",
                        CONTEXT.operationRef(),
                        BulkMode.UNIFORM_UPDATE,
                        BulkExecutionMode.SYNC,
                        ActionCollectionAtomicity.ATOMIC,
                        BulkProposalStatus.READY,
                        "tester",
                        "corr-sample",
                        1,
                        new BulkProposalTotals(1, 1, 1, 0),
                        mapper.createObjectNode(),
                        mapper.createObjectNode(),
                        List.of(),
                        List.of(),
                        now,
                        now.plusSeconds(300),
                        null
                ),
                List.of(new StoredBulkProposalItem(
                        proposalId, 0, "1", WireIdType.INTEGER, "v1",
                        BulkProposalItemResult.Decision.EXECUTABLE,
                        mapper.createObjectNode(), null, List.of()))
        );
        return proposalId;
    }

    private static Properties loadBundle(String classpathResource) throws IOException {
        Properties props = new Properties();
        try (var stream = PraxisBulkI18nAndDiagnosticTranslatorTest.class
                .getClassLoader()
                .getResourceAsStream(classpathResource)) {
            assertThat(stream).as("Classpath resource %s", classpathResource).isNotNull();
            try (var reader = new InputStreamReader(stream, StandardCharsets.UTF_8)) {
                props.load(reader);
            }
        }
        return props;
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
