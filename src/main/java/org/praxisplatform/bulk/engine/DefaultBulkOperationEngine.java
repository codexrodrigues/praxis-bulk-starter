package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.praxisplatform.bulk.api.BulkExecutionCompletedEvent;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkExecutionStartedEvent;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.api.BulkProposalEvaluatedEvent;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.StoredItemReadView;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainCreateAdapter;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation;
import org.praxisplatform.bulk.spi.BulkExecutor;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.rules.violation.PraxisRuleViolationException;
import org.praxisplatform.rules.violation.SlotViolationDetail;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkChangeOperator;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateItem;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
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
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Default Spring-native implementation of {@link BulkOperationEngine}.
 */
public class DefaultBulkOperationEngine implements BulkOperationEngine {

    private static final Class<?> SECURITY_ACCESS_DENIED =
            loadOptionalClass("org.springframework.security.access.AccessDeniedException");

    private final BulkProposalStore proposalStore;
    private final BulkExecutionStore executionStore;
    private final BulkResourceBindingResolver bindingResolver;
    private final BulkTenantScopeResolver tenantScopeResolver;
    private final BulkAuthorizationGuard authorizationGuard;
    private final BulkIntentRedactor intentRedactor;
    private final BulkDiagnosticTranslator diagnosticTranslator;
    private final List<BulkExecutor> executors;
    private final PlatformTransactionManager hostTransactionManager;
    private final PraxisBulkProperties properties;
    private final ObjectMapper mapper;
    private final ApplicationEventPublisher eventPublisher;
    private final BulkMetricsRecorder metricsRecorder;
    private final BulkMessageResolver messageResolver;
    private final String ownerInstanceId;

    public DefaultBulkOperationEngine(
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkResourceBindingResolver bindingResolver,
            BulkTenantScopeResolver tenantScopeResolver,
            BulkAuthorizationGuard authorizationGuard,
            BulkIntentRedactor intentRedactor,
            BulkDiagnosticTranslator diagnosticTranslator,
            List<BulkExecutor> executors,
            PlatformTransactionManager hostTransactionManager,
            PraxisBulkProperties properties,
            ObjectMapper mapper,
            ApplicationEventPublisher eventPublisher,
            BulkMetricsRecorder metricsRecorder
    ) {
        this(
                proposalStore,
                executionStore,
                bindingResolver,
                tenantScopeResolver,
                authorizationGuard,
                intentRedactor,
                diagnosticTranslator,
                executors,
                hostTransactionManager,
                properties,
                mapper,
                eventPublisher,
                metricsRecorder,
                BulkMessageResolver.defaults()
        );
    }

    public DefaultBulkOperationEngine(
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkResourceBindingResolver bindingResolver,
            BulkTenantScopeResolver tenantScopeResolver,
            BulkAuthorizationGuard authorizationGuard,
            BulkIntentRedactor intentRedactor,
            BulkDiagnosticTranslator diagnosticTranslator,
            List<BulkExecutor> executors,
            PlatformTransactionManager hostTransactionManager,
            PraxisBulkProperties properties,
            ObjectMapper mapper,
            ApplicationEventPublisher eventPublisher,
            BulkMetricsRecorder metricsRecorder,
            BulkMessageResolver messageResolver
    ) {
        this.proposalStore = Objects.requireNonNull(proposalStore, "proposalStore");
        this.executionStore = Objects.requireNonNull(executionStore, "executionStore");
        this.bindingResolver = Objects.requireNonNull(bindingResolver, "bindingResolver");
        this.tenantScopeResolver = Objects.requireNonNull(tenantScopeResolver, "tenantScopeResolver");
        this.authorizationGuard = Objects.requireNonNull(authorizationGuard, "authorizationGuard");
        this.intentRedactor = Objects.requireNonNull(intentRedactor, "intentRedactor");
        this.diagnosticTranslator = Objects.requireNonNull(diagnosticTranslator, "diagnosticTranslator");
        this.executors = List.copyOf(Objects.requireNonNull(executors, "executors"));
        this.hostTransactionManager = Objects.requireNonNull(hostTransactionManager, "hostTransactionManager");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.eventPublisher = eventPublisher;
        this.metricsRecorder = metricsRecorder == null ? BulkMetricsRecorder.NOOP : metricsRecorder;
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
        this.ownerInstanceId = (properties.getInstanceId() != null && !properties.getInstanceId().isBlank())
                ? properties.getInstanceId()
                : "bulk-" + UUID.randomUUID();
    }

    @Override
    public <F> BulkProposal evaluateUniform(
            BulkOperationContext context,
            BulkUniformEvaluationRequest<?, F> request
    ) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(request, "request");
        if (context.mode() != BulkMode.UNIFORM_UPDATE) {
            throw BulkExecutionException.invalid(
                    "BULK_MODE_MISMATCH", "Operation context does not match UNIFORM_UPDATE.")
                    .withMessageKey("praxis.bulk.protocol.mode.mismatch");
        }
        requireEnabledAndSupported(context, request.executionMode(), request);
        authorizationGuard.checkOperationAllowed(context);

        @SuppressWarnings("unchecked")
        BulkResourceBinding<Object, F> binding = (BulkResourceBinding<Object, F>) requireBinding(context.resourceKey());
        validateChangesAllowlist(binding.editableFields(), BulkMode.UNIFORM_UPDATE, request.changes());

        return runEvaluation(
                context,
                request.executionMode(),
                intentRedactor.redactUniform(context, targetCountHint(request.selection()), request.changes()),
                binding,
                evaluationInstant -> evaluateSelection(
                        context,
                        binding,
                        request.selection(),
                        evaluationInstant,
                        (id, wireId, expectedVersion, domainAdapter, fields) ->
                                domainAdapter.evaluate(
                                        id,
                                        expectedVersion,
                                        request.changes(),
                                        ResourceMutationContext.bulkEvaluation(BulkMode.UNIFORM_UPDATE, evaluationInstant),
                                        fields
                                )
                )
        );
    }

    @Override
    public BulkProposal evaluateItems(
            BulkOperationContext context,
            BulkItemEvaluationRequest<?> request
    ) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(request, "request");
        if (context.mode() != BulkMode.PER_ITEM_UPDATE) {
            throw BulkExecutionException.invalid(
                    "BULK_MODE_MISMATCH", "Operation context does not match PER_ITEM_UPDATE.")
                    .withMessageKey("praxis.bulk.protocol.mode.mismatch");
        }
        requireEnabledAndSupported(context, request.executionMode(), request);
        authorizationGuard.checkOperationAllowed(context);

        @SuppressWarnings("unchecked")
        BulkResourceBinding<Object, Object> binding =
                (BulkResourceBinding<Object, Object>) requireBinding(context.resourceKey());
        int maxTargets = effectiveMaxTargets(context);
        if (request.items().size() > maxTargets) {
            throw BulkExecutionException.invalid(
                    "BULK_TARGET_LIMIT_EXCEEDED",
                    "Requested targets exceed maximum limit of " + maxTargets + ".")
                    .withMessageKey("praxis.bulk.protocol.target.limit.exceeded.max", maxTargets);
        }
        for (BulkItemChange<?> item : request.items()) {
            validateChangesAllowlist(binding.editableFields(), BulkMode.PER_ITEM_UPDATE, item.changes());
        }

        return runEvaluation(
                context,
                request.executionMode(),
                intentRedactor.redactItems(context, request.items()),
                binding,
                evaluationInstant -> evaluatePerItemList(context, binding, request.items(), evaluationInstant)
        );
    }

    @Override
    public <P, F> BulkProposal evaluateDomainCommand(
            BulkOperationContext context,
            BulkCommandEvaluationRequest<P, ?, F> request
    ) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(request, "request");
        if (context.mode() != BulkMode.DOMAIN_COMMAND) {
            throw BulkExecutionException.invalid(
                    "BULK_MODE_MISMATCH", "Operation context does not match DOMAIN_COMMAND.")
                    .withMessageKey("praxis.bulk.protocol.mode.mismatch");
        }
        requireEnabledAndSupported(context, request.executionMode(), request);
        authorizationGuard.checkOperationAllowed(context);

        @SuppressWarnings("unchecked")
        BulkResourceBinding<Object, F> binding = (BulkResourceBinding<Object, F>) requireBinding(context.resourceKey());
        BulkDomainCommandAdapter<Object> command = binding.commandAdapters().get(context.operationId());
        if (command == null && !binding.atomicCommandHandlers().containsKey(context.operationId())) {
            throw BulkExecutionException.unavailable(
                    "No domain command adapter registered for operation: " + context.operationId());
        }
        if (command == null) {
            throw BulkExecutionException.unavailable(
                    "Domain command requires an evaluation adapter for preview: " + context.operationId());
        }
        JsonNode parametersNode;
        try {
            parametersNode = request.parameters() instanceof JsonNode node
                    ? node.deepCopy()
                    : mapper.valueToTree(request.parameters());
        } catch (IllegalArgumentException ex) {
            throw BulkExecutionException.invalid(
                    "BULK_PARAMETERS_INVALID", "Bulk command parameters could not be serialized.")
                    .withMessageKey("praxis.bulk.protocol.parameters.invalid");
        }

        return runEvaluation(
                context,
                request.executionMode(),
                intentRedactor.redactCommand(context, targetCountHint(request.selection()), parametersNode),
                binding,
                evaluationInstant -> evaluateSelection(
                        context,
                        binding,
                        request.selection(),
                        evaluationInstant,
                        (id, wireId, expectedVersion, domainAdapter, fields) ->
                                command.evaluate(id, expectedVersion, parametersNode)
                )
        );
    }

    @Override
    public BulkProposal evaluateCreate(
            BulkOperationContext context,
            BulkCreateEvaluationRequest<?> request
    ) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(request, "request");
        if (context.mode() != BulkMode.BULK_CREATE) {
            throw BulkExecutionException.invalid(
                    "BULK_MODE_MISMATCH", "Operation context does not match BULK_CREATE.")
                    .withMessageKey("praxis.bulk.protocol.mode.mismatch");
        }
        requireEnabledAndSupported(context, request.executionMode(), request);
        authorizationGuard.checkOperationAllowed(context);

        @SuppressWarnings("unchecked")
        BulkResourceBinding<Object, Object> binding =
                (BulkResourceBinding<Object, Object>) requireBinding(context.resourceKey());
        BulkDomainCreateAdapter<Object> createAdapter = binding.createAdapter();
        if (createAdapter == null) {
            throw BulkExecutionException.unavailable(
                    "No BulkDomainCreateAdapter registered for resourceKey: " + context.resourceKey());
        }
        int maxTargets = effectiveMaxTargets(context);
        if (request.items().size() > maxTargets) {
            throw BulkExecutionException.invalid(
                    "BULK_TARGET_LIMIT_EXCEEDED",
                    "Requested items exceed maximum limit of " + maxTargets + ".")
                    .withMessageKey("praxis.bulk.protocol.target.limit.exceeded.max", maxTargets);
        }

        return runEvaluation(
                context,
                request.executionMode(),
                intentRedactor.redactCreate(context, request.items()),
                binding,
                evaluationInstant -> evaluateCreateList(context, createAdapter, request.items(), evaluationInstant)
        );
    }

    private <ID, F> BulkProposal runEvaluation(
            BulkOperationContext context,
            BulkExecutionMode executionMode,
            JsonNode redactedIntent,
            BulkResourceBinding<ID, F> binding,
            EvaluationSimulation<ID, F> simulation
    ) {
        long startNanos = System.nanoTime();
        Instant now = Instant.now();
        UUID proposalId = UUID.randomUUID();
        TransactionTemplate evalTx = new TransactionTemplate(hostTransactionManager);
        evalTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        evalTx.setReadOnly(context.mode() != BulkMode.BULK_CREATE);
        evalTx.setTimeout(Math.max(5, Math.min(300, effectiveMaxTargets(context) * 2)));

        List<EvaluatedItem> evaluatedItems = evalTx.execute(status -> {
            status.setRollbackOnly();
            try {
                return simulation.run(now);
            } finally {
                status.setRollbackOnly();
                binding.domainAdapter().discardEvaluationState();
                if (binding.createAdapter() != null) {
                    binding.createAdapter().discardEvaluationState();
                }
            }
        });
        if (evaluatedItems == null) {
            evaluatedItems = List.of();
        }

        int targetCount = evaluatedItems.size();
        int executableCount = 0;
        int blockedCount = 0;
        for (EvaluatedItem entry : evaluatedItems) {
            if (entry.decision() == BulkProposalItemResult.Decision.EXECUTABLE) {
                executableCount++;
            } else {
                blockedCount++;
            }
        }

        BulkProposalStatus proposalStatus = (targetCount > 0 && blockedCount == 0)
                ? BulkProposalStatus.READY
                : BulkProposalStatus.BLOCKED;

        List<StoredBulkProposalItem> storedItems = new ArrayList<>(targetCount);
        for (int ordinal = 0; ordinal < targetCount; ordinal++) {
            EvaluatedItem entry = evaluatedItems.get(ordinal);
            JsonNode storedPlan = proposalStatus == BulkProposalStatus.READY ? entry.plan() : null;
            JsonNode redactedFacts = intentRedactor.redactFacts(context, entry.facts());
            List<ResourceCommandMessage> redactedItemDiagnostics =
                    intentRedactor.redactDiagnostics(context, entry.diagnostics());
            storedItems.add(new StoredBulkProposalItem(
                    proposalId,
                    ordinal,
                    WireIdType.serializeWire(entry.wireId()),
                    WireIdType.fromWire(entry.wireId()),
                    entry.observedVersion(),
                    entry.decision(),
                    storedPlan,
                    redactedFacts,
                    redactedItemDiagnostics
            ));
        }
        List<ResourceCommandMessage> proposalDiagnostics = new ArrayList<>();
        if (targetCount == 0) {
            proposalDiagnostics.add(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.VALIDATION,
                    "BULK_EMPTY_SELECTION",
                    messageResolver.resolve(
                            "praxis.bulk.proposal.summary.empty",
                            "Selection matched no targets."),
                    null,
                    Map.of()
            ));
        } else if (blockedCount > 0) {
            proposalDiagnostics.add(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.VALIDATION,
                    "BULK_PROPOSAL_HAS_BLOCKED_TARGETS",
                    messageResolver.resolveBlockedTargetsSummary(blockedCount, targetCount),
                    null,
                    Map.of()
            ));
            ResourceCommandMessage commonFieldFailure = findCommonFieldValidationFailure(storedItems);
            if (commonFieldFailure != null) {
                proposalDiagnostics.add(commonFieldFailure);
            }
        }

        List<ResourceCommandMessage> redactedProposalDiagnostics =
                intentRedactor.redactDiagnostics(context, proposalDiagnostics);
        BulkProposalTotals totals = new BulkProposalTotals(targetCount, targetCount, executableCount, blockedCount);
        JsonNode effectiveRedactedIntent = adjustRedactedTargetCount(redactedIntent, targetCount);
        Instant expiresAt = now.plus(effectiveProposalTtl(context));
        StoredBulkProposal storedProposal = new StoredBulkProposal(
                proposalId,
                context.tenantScope(),
                context.resourceKey(),
                context.operationId(),
                context.operationRef(),
                context.mode(),
                executionMode,
                context.atomicity(),
                proposalStatus,
                context.actor(),
                context.correlationId(),
                targetCount,
                totals,
                effectiveRedactedIntent,
                null,
                redactedProposalDiagnostics,
                List.of(),
                now,
                expiresAt,
                null,
                context.approvalPolicy()
        );

        proposalStore.saveProposal(storedProposal, storedItems);
        metricsRecorder.recordEvaluation(
                context.resourceKey(), context.mode(), proposalStatus, targetCount, System.nanoTime() - startNanos);
        publishEvent(new BulkProposalEvaluatedEvent(
                proposalId,
                context.tenantScope(),
                context.resourceKey(),
                context.operationId(),
                context.mode(),
                executionMode,
                context.atomicity(),
                proposalStatus,
                targetCount,
                context.actor(),
                context.correlationId(),
                now
        ));
        return storedProposal.toPublicProposal();
    }

    @SuppressWarnings("unchecked")
    private <ID, F> List<EvaluatedItem> evaluateSelection(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            BulkSelection<?, F> selection,
            Instant referenceInstant,
            TargetEvaluator<ID, F> evaluator
    ) {
        BulkDomainResourceAdapter<ID, F> domain = binding.domainAdapter();
        BulkIdentityCodec<Object, ID> codec = (BulkIdentityCodec<Object, ID>) binding.identityCodec();
        int maxTargets = effectiveMaxTargets(context);

        List<NormalizedTarget<ID>> normalizedTargets = new ArrayList<>();
        Set<ID> domainAllowedIds = null;

        if (selection.mode() == BulkSelectionMode.QUERY) {
            if (context.mode() != BulkMode.UNIFORM_UPDATE
                    || context.atomicity() != org.praxisplatform.uischema.action.ActionCollectionAtomicity.PER_ITEM) {
                throw BulkExecutionException.invalid(
                        "BULK_SELECTION_MODE_UNSUPPORTED",
                        "QUERY selection is only supported for UNIFORM_UPDATE with PER_ITEM atomicity.")
                        .withMessageKey("praxis.bulk.protocol.selection.mode.unsupported");
            }
            F filter;
            if (selection.filter() instanceof JsonNode node) {
                try {
                    filter = domain.readFilter(node);
                } catch (BulkExecutionException ex) {
                    throw ex;
                } catch (RuntimeException ex) {
                    throw BulkExecutionException.invalid("BULK_FILTER_INVALID", "Bulk query filter is invalid.")
                            .withMessageKey("praxis.bulk.protocol.filter.invalid");
                }
            } else {
                filter = selection.filter();
            }
            List<ID> excludedIds = new ArrayList<>();
            if (selection.excludedIds() != null) {
                for (Object rawExcluded : selection.excludedIds()) {
                    Object wire = toWireIdentity(codec, rawExcluded);
                    try {
                        excludedIds.add(codec.decode(wire));
                    } catch (RuntimeException ex) {
                        throw BulkExecutionException.invalid(
                                "BULK_TARGET_INVALID",
                                nonNullString(ex.getMessage(), "Excluded target identity is invalid."));
                    }
                }
            }
            List<ID> selected = selectIdentitiesSafely(domain, filter, null, excludedIds, maxTargets + 1);
            if (selected.size() > maxTargets) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_LIMIT_EXCEEDED",
                        "Query matched more than " + maxTargets + " targets.")
                        .withMessageKey("praxis.bulk.protocol.target.limit.exceeded.max", maxTargets);
            }
            Set<ID> seenQueryIds = new LinkedHashSet<>();
            for (ID domainId : selected) {
                if (domainId != null && seenQueryIds.add(domainId)) {
                    Object wire = codec.encode(domainId);
                    if (WireIdType.serializeWire(wire).length() > 255) {
                        throw BulkExecutionException.invalid(
                                "BULK_TARGET_INVALID",
                                "Target identity exceeds maximum wire length of 255 characters.");
                    }
                    normalizedTargets.add(new NormalizedTarget<>(domainId, wire, null, true));
                }
            }
        } else {
            if (selection.targets().size() > maxTargets) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_LIMIT_EXCEEDED",
                        "Explicit selection exceeds maximum limit of " + maxTargets + ".")
                        .withMessageKey("praxis.bulk.protocol.target.limit.exceeded.max", maxTargets);
            }
            List<ID> requestedIds = new ArrayList<>(selection.targets().size());
            Set<ID> seenExplicit = new HashSet<>();
            for (int i = 0; i < selection.targets().size(); i++) {
                BulkTarget<?> rawTarget = selection.targets().get(i);
                if (rawTarget.expectedVersion() != null && rawTarget.expectedVersion().length() > 255) {
                    throw BulkExecutionException.invalid(
                            "BULK_VERSION_INVALID",
                            "Target expectedVersion exceeds maximum length of 255 characters.");
                }
                Object wire = toWireIdentity(codec, rawTarget.id());
                try {
                    ID domainId = codec.decode(wire);
                    if (!seenExplicit.add(domainId)) {
                        throw BulkExecutionException.invalid(
                                "BULK_TARGET_DUPLICATE", "Duplicate target identity in bulk selection.")
                                .withMessageKey("praxis.bulk.protocol.target.duplicate");
                    }
                    requestedIds.add(domainId);
                    Object encoded = codec.encode(domainId);
                    if (WireIdType.serializeWire(encoded).length() > 255) {
                        throw BulkExecutionException.invalid(
                                "BULK_TARGET_INVALID",
                                "Target identity exceeds maximum wire length of 255 characters.");
                    }
                    normalizedTargets.add(new NormalizedTarget<>(
                            domainId, encoded, rawTarget.expectedVersion(), false));
                } catch (BulkExecutionException ex) {
                    throw ex;
                } catch (RuntimeException decodeEx) {
                    throw BulkExecutionException.invalid(
                            "BULK_TARGET_INVALID",
                            nonNullString(decodeEx.getMessage(), "Target identity is invalid."));
                }
            }
            if (!requestedIds.isEmpty()) {
                domainAllowedIds = new HashSet<>(
                        selectIdentitiesSafely(domain, null, requestedIds, List.of(), maxTargets));
            } else {
                domainAllowedIds = Set.of();
            }
        }

        List<EvaluatedItem> results = new ArrayList<>(normalizedTargets.size());
        for (NormalizedTarget<ID> target : normalizedTargets) {
            ResourceCommandMessage scopeFailure = targetScopeFailure(
                    context, target.domainId(), domainAllowedIds == null || domainAllowedIds.contains(target.domainId()));
            if (scopeFailure != null) {
                results.add(EvaluatedItem.blocked(target.wireId(), target.expectedVersion(), List.of(scopeFailure)));
                continue;
            }
            try {
                String expectedVersion = target.resolveVersionFromDomain()
                        ? domain.currentVersion(target.domainId())
                        : target.expectedVersion();
                BulkDomainResourceAdapter.Candidate candidate = evaluator.evaluate(
                        target.domainId(),
                        target.wireId(),
                        expectedVersion,
                        domain,
                        binding.editableFields()
                );
                String observedVersion = nonNullString(candidate.observedVersion(), expectedVersion);
                if (observedVersion != null && observedVersion.length() > 255) {
                    throw new IllegalArgumentException("Observed version exceeds maximum length of 255 characters.");
                }
                results.add(EvaluatedItem.executable(
                        target.wireId(),
                        observedVersion,
                        candidate.plan(),
                        candidate.facts()
                ));
            } catch (Exception failure) {
                var translated = diagnosticTranslator.translate(context, failure);
                results.add(EvaluatedItem.blocked(
                        target.wireId(),
                        target.expectedVersion(),
                        List.of(translated.message())
                ));
            } finally {
                domain.discardEvaluationState();
            }
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private <ID, F> List<EvaluatedItem> evaluatePerItemList(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            List<? extends BulkItemChange<?>> items,
            Instant referenceInstant
    ) {
        BulkDomainResourceAdapter<ID, F> domain = binding.domainAdapter();
        BulkIdentityCodec<Object, ID> codec = (BulkIdentityCodec<Object, ID>) binding.identityCodec();
        int maxTargets = effectiveMaxTargets(context);

        List<NormalizedItemChange<ID>> normalized = new ArrayList<>(items.size());
        List<ID> requestedIds = new ArrayList<>(items.size());
        Set<ID> seenIds = new HashSet<>();
        for (BulkItemChange<?> item : items) {
            if (item.expectedVersion() != null && item.expectedVersion().length() > 255) {
                throw BulkExecutionException.invalid(
                        "BULK_VERSION_INVALID",
                        "Target expectedVersion exceeds maximum length of 255 characters.")
                        .withMessageKey("praxis.bulk.protocol.version.invalid");
            }
            Object wire = toWireIdentity(codec, item.id());
            try {
                ID domainId = codec.decode(wire);
                if (!seenIds.add(domainId)) {
                    throw BulkExecutionException.invalid(
                            "BULK_TARGET_DUPLICATE", "Duplicate target identity in bulk selection.")
                            .withMessageKey("praxis.bulk.protocol.target.duplicate");
                }
                requestedIds.add(domainId);
                Object encoded = codec.encode(domainId);
                if (WireIdType.serializeWire(encoded).length() > 255) {
                    throw BulkExecutionException.invalid(
                            "BULK_TARGET_INVALID",
                            "Target identity exceeds maximum wire length of 255 characters.");
                }
                normalized.add(new NormalizedItemChange<>(
                        domainId, encoded, item.expectedVersion(), item.changes()));
            } catch (BulkExecutionException ex) {
                throw ex;
            } catch (RuntimeException decodeEx) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_INVALID",
                        nonNullString(decodeEx.getMessage(), "Target identity is invalid."));
            }
        }
        Set<ID> domainAllowedIds = requestedIds.isEmpty()
                ? Set.of()
                : new HashSet<>(selectIdentitiesSafely(domain, null, requestedIds, List.of(), maxTargets));

        List<EvaluatedItem> results = new ArrayList<>(normalized.size());
        for (NormalizedItemChange<ID> item : normalized) {
            ResourceCommandMessage scopeFailure = targetScopeFailure(
                    context, item.domainId(), domainAllowedIds.contains(item.domainId()));
            if (scopeFailure != null) {
                results.add(EvaluatedItem.blocked(item.wireId(), item.expectedVersion(), List.of(scopeFailure)));
                continue;
            }
            try {
                BulkDomainResourceAdapter.Candidate candidate = domain.evaluate(
                        item.domainId(),
                        item.expectedVersion(),
                        item.changes(),
                        ResourceMutationContext.bulkEvaluation(BulkMode.PER_ITEM_UPDATE, referenceInstant),
                        binding.editableFields()
                );
                String observedVersion = nonNullString(candidate.observedVersion(), item.expectedVersion());
                if (observedVersion != null && observedVersion.length() > 255) {
                    throw new IllegalArgumentException("Observed version exceeds maximum length of 255 characters.");
                }
                results.add(EvaluatedItem.executable(
                        item.wireId(),
                        observedVersion,
                        candidate.plan(),
                        candidate.facts()
                ));
            } catch (Exception failure) {
                var translated = diagnosticTranslator.translate(context, failure);
                results.add(EvaluatedItem.blocked(
                        item.wireId(),
                        item.expectedVersion(),
                        List.of(translated.message())
                ));
            } finally {
                domain.discardEvaluationState();
            }
        }
        return results;
    }

    private <ID> List<EvaluatedItem> evaluateCreateList(
            BulkOperationContext context,
            BulkDomainCreateAdapter<ID> createAdapter,
            List<? extends BulkCreateItem<?>> items,
            Instant referenceInstant
    ) {
        List<EvaluatedItem> results = new ArrayList<>(items.size());
        Set<String> seenClientItemIds = new HashSet<>();
        ResourceMutationContext mutationContext =
                ResourceMutationContext.bulkEvaluation(BulkMode.BULK_CREATE, referenceInstant);

        for (int ordinal = 0; ordinal < items.size(); ordinal++) {
            BulkCreateItem<?> item = items.get(ordinal);
            if (item == null || item.payload() == null) {
                throw BulkExecutionException.invalid("BULK_TARGET_INVALID", "Create item and payload are required.");
            }
            String rawClientId = item.clientItemId();
            String clientItemId = (rawClientId == null || rawClientId.isBlank())
                    ? "row:" + ordinal
                    : rawClientId.trim();
            if (clientItemId.length() > 255) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_INVALID",
                        "Create item clientItemId exceeds maximum wire length of 255 characters.");
            }
            if (!seenClientItemIds.add(clientItemId)) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_DUPLICATE", "Duplicate clientItemId in bulk create request.")
                        .withMessageKey("praxis.bulk.protocol.target.duplicate");
            }

            JsonNode payloadNode;
            try {
                payloadNode = item.payload() instanceof JsonNode node
                        ? node.deepCopy()
                        : mapper.valueToTree(item.payload());
            } catch (IllegalArgumentException ex) {
                var translated = diagnosticTranslator.translate(context, ex);
                results.add(EvaluatedItem.blocked(clientItemId, null, List.of(translated.message())));
                continue;
            }

            try {
                BulkDomainCreateAdapter.CreateCandidate candidate = createAdapter.evaluateCreate(
                        ordinal, clientItemId, payloadNode, mutationContext);
                if (candidate == null || candidate.plan() == null) {
                    throw new IllegalArgumentException("Bulk create evaluation produced no plan.");
                }
                results.add(EvaluatedItem.executable(
                        clientItemId,
                        null,
                        candidate.plan(),
                        candidate.facts()
                ));
            } catch (Exception failure) {
                var translated = diagnosticTranslator.translate(context, failure);
                results.add(EvaluatedItem.blocked(
                        clientItemId,
                        null,
                        List.of(translated.message())
                ));
            } finally {
                createAdapter.discardEvaluationState();
            }
        }
        return results;
    }

    private ResourceCommandMessage targetScopeFailure(BulkOperationContext context, Object domainId, boolean inScope) {
        try {
            if (inScope && authorizationGuard.isTargetAllowed(context, domainId)) {
                return null;
            }
        } catch (RuntimeException failure) {
            if (DefaultBulkDiagnosticTranslator.serviceUnavailableCode(failure) == null) {
                throw failure;
            }
            return diagnosticTranslator.translate(context, failure).message();
        }
        return new ResourceCommandMessage(
                ResourceCommandErrorCategory.PERMISSION,
                "BULK_TARGET_UNAVAILABLE",
                messageResolver.resolve(
                        "praxis.bulk.error.target.unavailable",
                        "Target is unavailable or not authorized for this bulk operation."),
                null,
                Map.of());
    }

    @Override
    public BulkExecution confirm(
            BulkOperationContext context,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(request, "request");
        if (!properties.isEnabled()) {
            throw BulkExecutionException.disabled();
        }
        if (isOperationDisabled(context.operationId())) {
            throw BulkExecutionException.unavailable("Bulk operation is disabled: " + context.operationId());
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw BulkExecutionException.badRequest("BULK_IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key header is required.")
                    .withMessageKey("praxis.bulk.protocol.idempotency.key.required");
        }
        String trimmedIdempotencyKey = idempotencyKey.trim();
        if (trimmedIdempotencyKey.length() > 255) {
            throw BulkExecutionException.badRequest(
                    "BULK_IDEMPOTENCY_KEY_INVALID",
                    "Idempotency-Key exceeds maximum length of 255 characters.")
                    .withMessageKey("praxis.bulk.protocol.idempotency.key.invalid");
        }
        authorizationGuard.checkOperationAllowed(context);

        UUID proposalId = parseUuid(request.proposalId(), "proposalId");
        proposalStore.findProposal(context.tenantScope(), context.resourceKey(), proposalId)
                .ifPresent(existingProposal -> {
                    boolean sameOperation = existingProposal.operationId().equals(context.operationId());
                    BulkApprovalPolicy effectivePolicy = sameOperation
                            ? effectiveApprovalPolicy(context, existingProposal)
                            : existingProposal.effectiveApprovalPolicy();
                    if (effectivePolicy == BulkApprovalPolicy.FOUR_EYES
                            && equalsNormalizedActor(existingProposal.actor(), context.actor())) {
                        throw BulkExecutionException.forbidden(
                                "Four-eyes approval requires a confirming actor different from the proposal creator.")
                                .withMessageKey("praxis.bulk.protocol.forbidden.four.eyes");
                    }
                    authorizationGuard.checkConfirmAllowed(
                            context.tenantScope(),
                            context.resourceKey(),
                            existingProposal.operationId(),
                            existingProposal.actor(),
                            context.actor(),
                            effectivePolicy
                    );
                    if (existingProposal.consumedAt() == null
                            && sameOperation
                            && (existingProposal.mode() != context.mode()
                            || existingProposal.atomicity() != context.atomicity()
                            || existingProposal.effectiveApprovalPolicy() != context.approvalPolicy())) {
                        throw BulkExecutionException.conflict(
                                "BULK_PROPOSAL_CONTRACT_MISMATCH",
                                "Bulk proposal mode, atomicity, or approvalPolicy no longer matches the active operation contract.")
                                .withMessageKey("praxis.bulk.protocol.proposal.contract.mismatch");
                    }
                });

        Instant now = Instant.now();
        Instant leaseExpiresAt = now.plus(properties.getExecutionLeaseDuration());

        ConfirmReservation reservation = executionStore.reserveConfirmation(
                context.tenantScope(),
                context.resourceKey(),
                context.operationId(),
                proposalId,
                trimmedIdempotencyKey,
                context.actor(),
                context.correlationId(),
                ownerInstanceId,
                leaseExpiresAt,
                properties.getMaxConcurrentPerTenant(),
                properties.getMaxConcurrentGlobal(),
                now
        );

        return switch (reservation) {
            case ConfirmReservation.IdempotentReplay replay -> {
                StoredBulkExecution existing = replay.existingExecution();
                authorizationGuard.checkExecutionReadAllowed(
                        context.tenantScope(),
                        context.resourceKey(),
                        existing.operationId(),
                        resolveProposalOwnerActor(existing),
                        existing.actor(),
                        context.actor()
                );
                yield existing.toPublicExecution();
            }
            case ConfirmReservation.IdempotencyKeyConflict conflict -> {
                boolean sameActor = executionStore.findExecution(
                                context.tenantScope(), context.resourceKey(), conflict.existingExecutionId())
                        .map(existing -> Objects.equals(existing.actor(), context.actor()))
                        .orElse(false);
                Map<String, Object> metadata = sameActor
                        ? Map.of("existingExecutionId", conflict.existingExecutionId().toString())
                        : Map.of();
                throw BulkExecutionException.conflict(
                        "BULK_IDEMPOTENCY_KEY_CONFLICT",
                        "Idempotency-Key already used for a different bulk proposal.",
                        metadata
                ).withMessageKey("praxis.bulk.protocol.idempotency.key.conflict");
            }
            case ConfirmReservation.ConcurrencyLimitExceeded limit -> throw BulkExecutionException.tooManyRequests(
                    (limit.globalLimit() ? "Global" : "Tenant")
                            + " active bulk execution limit exceeded ("
                            + limit.activeCount() + "/" + limit.limit() + ")."
            ).withMessageKey(
                    limit.globalLimit()
                            ? "praxis.bulk.protocol.concurrency.limit.global"
                            : "praxis.bulk.protocol.concurrency.limit.tenant",
                    limit.activeCount(),
                    limit.limit());
            case ConfirmReservation.ProposalNotFound ignored -> throw BulkExecutionException.notFound(
                    "BULK_PROPOSAL_NOT_FOUND", "Bulk proposal was not found for this scope.")
                    .withMessageKey("praxis.bulk.protocol.proposal.not.found");
            case ConfirmReservation.ProposalExpired expired -> {
                safePurgeProposalPlans(proposalId);
                throw BulkExecutionException.expired(
                        "Bulk proposal expired at " + expired.expiredAt() + ".")
                        .withMessageKey("praxis.bulk.protocol.proposal.expired.at", expired.expiredAt().toString());
            }
            case ConfirmReservation.ProposalBlocked ignored -> throw BulkExecutionException.conflict(
                    "BULK_PROPOSAL_BLOCKED", "Blocked bulk proposals cannot be confirmed.")
                    .withMessageKey("praxis.bulk.protocol.proposal.blocked");
            case ConfirmReservation.ProposalAlreadyConsumed consumed -> throw BulkExecutionException.conflict(
                    "BULK_PROPOSAL_CONSUMED",
                    "Bulk proposal was already consumed at " + consumed.consumedAt() + ".")
                    .withMessageKey("praxis.bulk.protocol.proposal.consumed.at", consumed.consumedAt().toString());
            case ConfirmReservation.Reserved reserved -> executeReserved(context, reserved);
        };
    }

    @SuppressWarnings("unchecked")
    private <ID, F> BulkExecution executeReserved(
            BulkOperationContext context,
            ConfirmReservation.Reserved reserved
    ) {
        StoredBulkProposal proposal = reserved.proposal();
        StoredBulkExecution execution = reserved.execution();
        long startNanos = System.nanoTime();
        publishEvent(new BulkExecutionStartedEvent(
                execution.executionId(),
                execution.proposalId(),
                execution.tenantScope(),
                execution.resourceKey(),
                execution.operationId(),
                execution.mode(),
                execution.executionMode(),
                execution.atomicity(),
                execution.actor(),
                execution.correlationId(),
                execution.createdAt()
        ));

        BulkExecution result = null;
        try {
            BulkResourceBinding<ID, F> binding = (BulkResourceBinding<ID, F>) requireBinding(context.resourceKey());
            BulkExecutor executor = requireExecutor(proposal.executionMode());
            result = executor.execute(context, binding, proposal, execution);
        } catch (Throwable unexpected) {
            markInterruptedForReconciliation(execution);
            throw unexpected;
        } finally {
            if (result == null
                    || result.status().terminal()
                    || result.status() == org.praxisplatform.uischema.bulk.BulkExecutionStatus.RECONCILIATION_REQUIRED) {
                safePurgeProposalPlans(proposal.proposalId());
            }
        }
        metricsRecorder.recordExecution(
                execution.resourceKey(),
                execution.mode(),
                execution.executionMode(),
                execution.atomicity(),
                result.status(),
                result.totals().targetCount(),
                System.nanoTime() - startNanos
        );
        publishEvent(new BulkExecutionCompletedEvent(
                execution.executionId(),
                execution.proposalId(),
                execution.tenantScope(),
                execution.resourceKey(),
                execution.operationId(),
                execution.mode(),
                execution.executionMode(),
                execution.atomicity(),
                result.status(),
                result.totals(),
                execution.actor(),
                execution.correlationId(),
                Instant.now()
        ));
        return result;
    }

    private void markInterruptedForReconciliation(StoredBulkExecution execution) {
        try {
            var current = executionStore.findExecution(
                    execution.tenantScope(), execution.resourceKey(), execution.executionId()).orElse(execution);
            if (current.status().terminal()
                    || current.status() == org.praxisplatform.uischema.bulk.BulkExecutionStatus.RECONCILIATION_REQUIRED) {
                return;
            }
            Instant updatedAt = Instant.now();
            if (updatedAt.isBefore(current.createdAt())) {
                updatedAt = current.createdAt();
            }
            executionStore.updateExecution(
                    current.executionId(),
                    org.praxisplatform.uischema.bulk.BulkExecutionStatus.RECONCILIATION_REQUIRED,
                    current.totals(),
                    List.of(new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                            "BULK_EXECUTION_INTERRUPTED",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.summary.interrupted",
                                    "Bulk execution failed unexpectedly; reconciliation required."),
                            null,
                            Map.of()
                    )),
                    current.batchJobExecutionId(),
                    null,
                    updatedAt,
                    null
            );
        } catch (RuntimeException ignored) {
            // Preserve original exception when recovery update also fails.
        }
    }

    @Override
    public BulkProposal getProposal(String resourceKey, UUID proposalId) {
        String tenantScope = tenantScopeResolver.currentTenantScope();
        String currentActor = tenantScopeResolver.currentActor();
        StoredBulkProposal proposal = proposalStore.findProposal(tenantScope, resourceKey, proposalId)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_PROPOSAL_NOT_FOUND", "Bulk proposal not found.")
                        .withMessageKey("praxis.bulk.protocol.proposal.not.found"));
        authorizationGuard.checkProposalReadAllowed(
                tenantScope,
                resourceKey,
                proposal.operationId(),
                proposal.actor(),
                currentActor,
                proposal.effectiveApprovalPolicy()
        );
        if (!proposal.expiresAt().isAfter(Instant.now())) {
            safePurgeProposalPlans(proposal.proposalId());
        }
        return proposal.toPublicProposal();
    }

    @Override
    public CursorPage<BulkProposalItemResult<Object>> getProposalResults(
            String resourceKey,
            UUID proposalId,
            int size,
            String afterCursor
    ) {
        String tenantScope = tenantScopeResolver.currentTenantScope();
        String currentActor = tenantScopeResolver.currentActor();
        StoredBulkProposal proposal = proposalStore.findProposal(tenantScope, resourceKey, proposalId)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_PROPOSAL_NOT_FOUND", "Bulk proposal not found.")
                        .withMessageKey("praxis.bulk.protocol.proposal.not.found"));
        authorizationGuard.checkProposalReadAllowed(
                tenantScope,
                resourceKey,
                proposal.operationId(),
                proposal.actor(),
                currentActor,
                proposal.effectiveApprovalPolicy()
        );
        if (!proposal.expiresAt().isAfter(Instant.now())) {
            safePurgeProposalPlans(proposal.proposalId());
        }
        int normalizedSize = normalizePageSize(size);
        Integer afterOrdinal = KeysetCursorCodec.decodeNullable(afterCursor);
        CursorPage<StoredBulkProposalItem> page = proposalStore.findProposalItems(
                tenantScope, resourceKey, proposalId, normalizedSize, afterOrdinal);
        List<StoredItemReadView> readViews = page.content().stream()
                .map(item -> new StoredItemReadView(item.targetWireId(), item.targetWireIdType(), item.facts()))
                .toList();
        authorizationGuard.checkProposalItemsReadAllowed(
                tenantScope,
                resourceKey,
                proposal.operationId(),
                proposal.actor(),
                currentActor,
                proposal.effectiveApprovalPolicy(),
                readViews
        );
        List<BulkProposalItemResult<Object>> wireItems = page.content().stream()
                .map(StoredBulkProposalItem::toPublicItemResult)
                .toList();
        return new CursorPage<>(wireItems, page.next(), page.prev(), normalizedSize);
    }

    @Override
    public BulkExecution getExecution(String resourceKey, UUID executionId) {
        String tenantScope = tenantScopeResolver.currentTenantScope();
        String currentActor = tenantScopeResolver.currentActor();
        StoredBulkExecution execution = executionStore.findExecution(tenantScope, resourceKey, executionId)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_EXECUTION_NOT_FOUND", "Bulk execution not found.")
                        .withMessageKey("praxis.bulk.protocol.execution.not.found"));
        authorizationGuard.checkExecutionReadAllowed(
                tenantScope,
                resourceKey,
                execution.operationId(),
                resolveProposalOwnerActor(execution),
                execution.actor(),
                currentActor
        );
        return execution.toPublicExecution();
    }

    @Override
    public CursorPage<BulkItemResult<Object>> getExecutionResults(
            String resourceKey,
            UUID executionId,
            int size,
            String afterCursor
    ) {
        String tenantScope = tenantScopeResolver.currentTenantScope();
        String currentActor = tenantScopeResolver.currentActor();
        StoredBulkExecution execution = executionStore.findExecution(tenantScope, resourceKey, executionId)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_EXECUTION_NOT_FOUND", "Bulk execution not found.")
                        .withMessageKey("praxis.bulk.protocol.execution.not.found"));
        String ownerActor = resolveProposalOwnerActor(execution);
        authorizationGuard.checkExecutionReadAllowed(
                tenantScope, resourceKey, execution.operationId(), ownerActor, execution.actor(), currentActor);
        int normalizedSize = normalizePageSize(size);
        Integer afterOrdinal = KeysetCursorCodec.decodeNullable(afterCursor);
        CursorPage<StoredBulkExecutionItem> page = executionStore.findExecutionItems(
                tenantScope, resourceKey, executionId, normalizedSize, afterOrdinal);
        List<StoredItemReadView> readViews = page.content().stream()
                .map(item -> new StoredItemReadView(item.targetWireId(), item.targetWireIdType(), item.facts()))
                .toList();
        authorizationGuard.checkExecutionItemsReadAllowed(
                tenantScope, resourceKey, execution.operationId(), ownerActor, execution.actor(), currentActor, readViews);
        List<BulkItemResult<Object>> wireItems = page.content().stream()
                .map(StoredBulkExecutionItem::toPublicItemResult)
                .toList();
        return new CursorPage<>(wireItems, page.next(), page.prev(), normalizedSize);
    }

    @Override
    public BulkExecution cancelExecution(String resourceKey, UUID executionId) {
        String tenantScope = tenantScopeResolver.currentTenantScope();
        String currentActor = tenantScopeResolver.currentActor();
        StoredBulkExecution execution = executionStore.findExecution(tenantScope, resourceKey, executionId)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_EXECUTION_NOT_FOUND", "Bulk execution not found.")
                        .withMessageKey("praxis.bulk.protocol.execution.not.found"));
        authorizationGuard.checkExecutionReadAllowed(
                tenantScope,
                resourceKey,
                execution.operationId(),
                resolveProposalOwnerActor(execution),
                execution.actor(),
                currentActor
        );
        if (!execution.status().terminal()) {
            executionStore.markCancelRequested(tenantScope, resourceKey, executionId, Instant.now());
            safePurgeProposalPlans(execution.proposalId());
            for (BulkExecutor executor : executors) {
                if (executor.supports(execution.executionMode())) {
                    var maybeUpdated = executor.requestCancel(execution);
                    if (maybeUpdated.isPresent()) {
                        return maybeUpdated.get();
                    }
                }
            }
        } else {
            safePurgeProposalPlans(execution.proposalId());
        }
        return executionStore.findExecution(tenantScope, resourceKey, executionId)
                .map(StoredBulkExecution::toPublicExecution)
                .orElseThrow(() -> BulkExecutionException.notFound(
                        "BULK_EXECUTION_NOT_FOUND", "Bulk execution not found.")
                        .withMessageKey("praxis.bulk.protocol.execution.not.found"));
    }

    private String resolveProposalOwnerActor(StoredBulkExecution execution) {
        if (execution.proposalActor() != null && !execution.proposalActor().isBlank()) {
            return execution.proposalActor();
        }
        return proposalStore.findProposal(execution.tenantScope(), execution.resourceKey(), execution.proposalId())
                .map(StoredBulkProposal::actor)
                .orElseGet(execution::effectiveProposalActor);
    }

    private static BulkApprovalPolicy effectiveApprovalPolicy(
            BulkOperationContext context,
            StoredBulkProposal proposal
    ) {
        if (proposal.effectiveApprovalPolicy() == BulkApprovalPolicy.FOUR_EYES
                || context.approvalPolicy() == BulkApprovalPolicy.FOUR_EYES) {
            return BulkApprovalPolicy.FOUR_EYES;
        }
        return BulkApprovalPolicy.SINGLE_OWNER;
    }

    private static boolean equalsNormalizedActor(String left, String right) {
        if (left == null || right == null) {
            return false;
        }
        String a = left.trim();
        String b = right.trim();
        return !a.isEmpty() && a.equals(b);
    }

    private void safePurgeProposalPlans(UUID proposalId) {
        if (proposalId == null) {
            return;
        }
        try {
            proposalStore.purgeProposalPlans(proposalId);
        } catch (RuntimeException ignored) {
            // Best-effort defensive cleanup must not mask primary execution outcome or error.
        }
    }

    private void requireEnabledAndSupported(
            BulkOperationContext context,
            BulkExecutionMode executionMode,
            Object rawPayload
    ) {
        if (!properties.isEnabled()) {
            throw BulkExecutionException.disabled();
        }
        if (isOperationDisabled(context.operationId())) {
            throw BulkExecutionException.unavailable("Bulk operation is disabled: " + context.operationId());
        }
        requireExecutor(executionMode);
        int maxBytes = effectiveMaxRequestBytes(context);
        try {
            byte[] serialized = mapper.writeValueAsBytes(rawPayload);
            if (serialized.length > maxBytes) {
                throw BulkExecutionException.invalid(
                        "BULK_REQUEST_TOO_LARGE",
                        "Bulk evaluation payload exceeds maximum bytes (" + maxBytes + ").")
                        .withMessageKey("praxis.bulk.protocol.request.too.large.max", maxBytes);
            }
        } catch (BulkExecutionException ex) {
            throw ex;
        } catch (Exception ex) {
            throw BulkExecutionException.invalid(
                    "BULK_PAYLOAD_INVALID",
                    "Bulk evaluation payload could not be serialized.")
                    .withMessageKey("praxis.bulk.protocol.payload.invalid");
        }
    }

    private boolean isOperationDisabled(String operationId) {
        var override = properties.getOperations().get(operationId);
        return override != null && Boolean.FALSE.equals(override.getEnabled());
    }

    private <ID, F> List<ID> selectIdentitiesSafely(
            BulkDomainResourceAdapter<ID, F> domain,
            F filter,
            Collection<ID> included,
            Collection<ID> excluded,
            int maxTargets
    ) {
        try {
            List<ID> selected = domain.selectBulkIdentities(filter, included, excluded, maxTargets);
            return selected == null ? List.of() : selected;
        } catch (BulkExecutionException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            String unavailableCode = DefaultBulkDiagnosticTranslator.serviceUnavailableCode(ex);
            if (unavailableCode != null) {
                throw new BulkExecutionException(HttpStatus.SERVICE_UNAVAILABLE, unavailableCode,
                        "A service required for bulk target selection is unavailable.", null, Map.of(), ex);
            }
            if (SECURITY_ACCESS_DENIED != null && findCauseOfType(ex, SECURITY_ACCESS_DENIED) != null) {
                throw BulkExecutionException.forbidden("Not authorized to select targets for this bulk operation.")
                        .withMessageKey("praxis.bulk.protocol.forbidden");
            }
            PraxisRuleViolationException rules = findCauseOfType(ex, PraxisRuleViolationException.class);
            if (rules != null) {
                HttpStatus status = rules.getHttpStatus() == 409 ? HttpStatus.CONFLICT : HttpStatus.UNPROCESSABLE_ENTITY;
                String code = "BULK_RULE_VIOLATION";
                String message = "Domain rule rejected target selection.";
                if (rules.getViolations() != null && !rules.getViolations().isEmpty()) {
                    SlotViolationDetail first = rules.getViolations().getFirst();
                    code = nonNullString(first.code(), code);
                    String joined = rules.getViolations().stream()
                            .map(SlotViolationDetail::messagePtBr)
                            .filter(msg -> msg != null && !msg.isBlank())
                            .map(String::trim)
                            .distinct()
                            .limit(3)
                            .collect(Collectors.joining("; "));
                    message = nonNullString(joined, message);
                }
                throw new BulkExecutionException(status, code, message, null, Map.of(), ex);
            }
            if (hasCauseOfType(ex, TransactionTimedOutException.class)
                    || hasCauseOfType(ex, QueryTimeoutException.class)) {
                throw new BulkExecutionException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "BULK_SELECTION_TIMEOUT",
                        "Bulk target selection timed out.",
                        null,
                        Map.of(),
                        ex
                );
            }
            throw BulkExecutionException.invalid(
                    "BULK_SELECTION_FAILED",
                    "Bulk target selection failed.")
                    .withMessageKey("praxis.bulk.protocol.selection.failed");
        }
    }

    private static boolean hasCauseOfType(Throwable error, Class<?> expected) {
        return expected != null && findCauseOfType(error, expected) != null;
    }

    @SuppressWarnings("unchecked")
    private static <T> T findCauseOfType(Throwable error, Class<T> expected) {
        if (expected == null) {
            return null;
        }
        Throwable current = error;
        int depth = 0;
        while (current != null && depth++ < 32) {
            if (expected.isInstance(current)) {
                return (T) current;
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return null;
    }

    private static Class<?> loadOptionalClass(String name) {
        try {
            return Class.forName(name, false, DefaultBulkOperationEngine.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError missing) {
            return null;
        }
    }

    private BulkExecutor requireExecutor(BulkExecutionMode executionMode) {
        return executors.stream()
                .filter(e -> e.supports(executionMode))
                .findFirst()
                .orElseThrow(() -> BulkExecutionException.invalid(
                        "BULK_EXECUTION_MODE_UNSUPPORTED",
                        "Execution mode is not supported by any configured BulkExecutor: " + executionMode)
                        .withMessageKey("praxis.bulk.protocol.execution.mode.unsupported"));
    }

    private BulkResourceBinding<?, ?> requireBinding(String resourceKey) {
        return bindingResolver.resolve(resourceKey)
                .orElseThrow(() -> BulkExecutionException.unavailable(
                        "No BulkResourceBinding registered for resourceKey: " + resourceKey));
    }

    private static ResourceCommandMessage findCommonFieldValidationFailure(List<StoredBulkProposalItem> storedItems) {
        ResourceCommandMessage shared = null;
        for (StoredBulkProposalItem item : storedItems) {
            if (item.decision() != BulkProposalItemResult.Decision.BLOCKED) {
                continue;
            }
            List<ResourceCommandMessage> diagnostics = item.diagnostics();
            if (diagnostics == null || diagnostics.isEmpty()) {
                return null;
            }
            ResourceCommandMessage first = diagnostics.getFirst();
            if (first == null
                    || first.category() != ResourceCommandErrorCategory.VALIDATION
                    || first.code() == null
                    || !first.code().startsWith("BULK_FIELD_")) {
                return null;
            }
            if (shared == null) {
                shared = first;
            } else if (!Objects.equals(shared, first)) {
                return null;
            }
        }
        return shared;
    }

    private static void validateChangesAllowlist(
            BulkEditableFields editableFields,
            BulkMode mode,
            Collection<BulkFieldChange> changes
    ) {
        if (editableFields == null) {
            throw BulkExecutionException.unavailable(
                    "BulkEditableFields metadata is missing for update mode " + mode + ".");
        }
        Set<String> writable = editableFields.writableFields(mode);
        Set<String> clearable = editableFields.clearableFields(mode);
        for (BulkFieldChange change : changes) {
            if (!writable.contains(change.field())) {
                throw BulkExecutionException.invalid(
                        "BULK_FIELD_NOT_EDITABLE",
                        "Field '" + change.field() + "' is not editable in mode " + mode + ".")
                        .withMessageKey("praxis.bulk.protocol.field.not.editable.named", change.field(), mode.name());
            }
            if (change.operator() == BulkChangeOperator.CLEAR && !clearable.contains(change.field())) {
                throw BulkExecutionException.invalid(
                        "BULK_FIELD_NOT_CLEARABLE",
                        "Field '" + change.field() + "' cannot be cleared in mode " + mode + ".")
                        .withMessageKey("praxis.bulk.protocol.field.not.clearable.named", change.field(), mode.name());
            }
        }
    }

    private <ID> Object toWireIdentity(BulkIdentityCodec<Object, ID> codec, Object raw) {
        if (raw == null) {
            throw BulkExecutionException.invalid("BULK_TARGET_INVALID", "Target id must not be null.");
        }
        try {
            Object wire = codec.readWire(mapper.valueToTree(raw));
            if (WireIdType.serializeWire(wire).length() > 255) {
                throw BulkExecutionException.invalid(
                        "BULK_TARGET_INVALID",
                        "Target identity exceeds maximum wire length of 255 characters.");
            }
            return wire;
        } catch (BulkExecutionException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            throw BulkExecutionException.invalid(
                    "BULK_TARGET_INVALID",
                    nonNullString(ex.getMessage(), "Target identity does not match expected wire format."));
        }
    }

    private int effectiveMaxTargets(BulkOperationContext context) {
        return Math.min(
                BulkLimitsResolver.maxTargets(properties, context.operationId(), context.atomicity()),
                context.maxTargets()
        );
    }

    private int effectiveMaxRequestBytes(BulkOperationContext context) {
        return BulkLimitsResolver.maxRequestBytes(properties, context.operationId());
    }

    private Duration effectiveProposalTtl(BulkOperationContext context) {
        return BulkLimitsResolver.proposalTtl(properties, context.operationId(), context.approvalPolicy());
    }

    private int normalizePageSize(int requested) {
        int raw = requested <= 0 ? properties.getDefaultPageSize() : requested;
        return Math.max(1, Math.min(raw, properties.getMaxPageSize()));
    }

    private static int targetCountHint(BulkSelection<?, ?> selection) {
        return selection.mode() == BulkSelectionMode.EXPLICIT && selection.targets() != null
                ? selection.targets().size()
                : 0;
    }

    private JsonNode adjustRedactedTargetCount(JsonNode node, int actualCount) {
        if (node instanceof ObjectNode obj) {
            ObjectNode copy = obj.deepCopy();
            copy.put("targetCount", actualCount);
            return copy;
        }
        return node;
    }

    private static UUID parseUuid(String raw, String field) {
        try {
            return UUID.fromString(raw.trim());
        } catch (RuntimeException ex) {
            throw BulkExecutionException.badRequest("BULK_INVALID_UUID", "Invalid UUID for " + field + ".")
                    .withMessageKey("praxis.bulk.protocol.invalid.uuid.field", field);
        }
    }

    private static String nonNullString(String preferred, String fallback) {
        return (preferred != null && !preferred.isBlank()) ? preferred : fallback;
    }

    private void publishEvent(Object event) {
        if (eventPublisher != null) {
            eventPublisher.publishEvent(event);
        }
    }

    @FunctionalInterface
    private interface EvaluationSimulation<ID, F> {
        List<EvaluatedItem> run(Instant referenceInstant);
    }

    @FunctionalInterface
    private interface TargetEvaluator<ID, F> {
        BulkDomainResourceAdapter.Candidate evaluate(
                ID domainId,
                Object wireId,
                String expectedVersion,
                BulkDomainResourceAdapter<ID, F> domain,
                BulkEditableFields editableFields
        );
    }

    private record NormalizedTarget<ID>(
            ID domainId,
            Object wireId,
            String expectedVersion,
            boolean resolveVersionFromDomain
    ) {}

    private record NormalizedItemChange<ID>(
            ID domainId,
            Object wireId,
            String expectedVersion,
            List<BulkFieldChange> changes
    ) {}

    private record EvaluatedItem(
            Object wireId,
            String observedVersion,
            BulkProposalItemResult.Decision decision,
            JsonNode plan,
            JsonNode facts,
            List<ResourceCommandMessage> diagnostics
    ) {
        static EvaluatedItem executable(Object wireId, String observedVersion, JsonNode plan, JsonNode facts) {
            return new EvaluatedItem(
                    wireId,
                    observedVersion,
                    BulkProposalItemResult.Decision.EXECUTABLE,
                    plan,
                    facts,
                    List.of()
            );
        }

        static EvaluatedItem blocked(Object wireId, String observedVersion, List<ResourceCommandMessage> diagnostics) {
            List<ResourceCommandMessage> safe = (diagnostics == null || diagnostics.isEmpty())
                    ? List.of(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.VALIDATION,
                    "BULK_TARGET_INVALID",
                    "Target could not be evaluated.",
                    null,
                    Map.of()))
                    : diagnostics;
            return new EvaluatedItem(
                    wireId,
                    observedVersion,
                    BulkProposalItemResult.Decision.BLOCKED,
                    null,
                    null,
                    safe
            );
        }
    }
}
