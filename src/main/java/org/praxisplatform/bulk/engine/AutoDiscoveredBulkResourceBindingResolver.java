package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.AnnotatedMember;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.models.SpecVersion;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.praxisplatform.bulk.spi.BulkBindingContributionContext;
import org.praxisplatform.bulk.spi.BulkDomainCreateAdapter;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.annotation.WorkflowAction;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkOperationBinding;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.concurrency.ResourceVersionEtagService;
import org.praxisplatform.uischema.concurrency.ResourceVersionScope;
import org.praxisplatform.uischema.controller.base.AbstractResourceQueryController;
import org.praxisplatform.uischema.extension.annotation.UISchema;
import org.praxisplatform.uischema.openapi.CanonicalOpenApiGroupSnapshot;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.CanonicalRequestBodyBinding;
import org.praxisplatform.uischema.openapi.CanonicalRequestSchema;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.service.base.AbstractBaseResourceService;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

/**
 * Zero-glue {@link BulkResourceBindingResolver} that automatically synthesizes
 * {@link BulkResourceBinding} instances for {@link ApiResource} controllers backed by
 * {@link AbstractBaseResourceService} when they declare {@link BulkResourceOperations},
 * {@link BulkEditable}, {@link BulkOperation}, or {@link WorkflowAction} with
 * {@link ActionScope#COLLECTION}.
 *
 * <p>Performs zero controller or OpenAPI scanning at construction time to avoid Spring
 * initialization cycles. All lookups and caches are lazily populated on first {@link #resolve(String)}
 * and remain thread-safe.</p>
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public class AutoDiscoveredBulkResourceBindingResolver implements BulkResourceBindingResolver {

    private record DiscoveredResource(
            String resourceKey,
            Class<?> controllerClass,
            AbstractBaseResourceService service,
            @Nullable BulkResourceOperations declaration,
            @Nullable Class<?> createDtoClass,
            @Nullable Class<?> updateDtoClass,
            boolean supportsBulkCreate
    ) {}

    private record CachedEditableFields(
            String group,
            @Nullable Object cacheToken,
            BulkEditableFields fields
    ) {}

    private final BulkBindingContributionContext context;
    private final ConcurrentHashMap<String, BulkDomainResourceAdapter> adapterCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BulkDomainCreateAdapter> createAdapterCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CachedEditableFields> editableCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BulkEditableFields> fallbackEditableCache = new ConcurrentHashMap<>();
    private volatile @Nullable Map<String, DiscoveredResource> discoveredByKey;

    public AutoDiscoveredBulkResourceBindingResolver(BulkBindingContributionContext context) {
        this.context = Objects.requireNonNull(context, "context is required");
    }

    @Override
    public Optional<BulkResourceBinding<?, ?>> resolve(String resourceKey) {
        if (!StringUtils.hasText(resourceKey)) {
            return Optional.empty();
        }
        String key = resourceKey.trim();
        DiscoveredResource discovered = discoverResources().get(key);
        if (discovered == null) {
            return Optional.empty();
        }

        ResourceVersionEtagService etags = context.etagService();
        if (etags == null) {
            throw new IllegalStateException(
                    "ResourceVersionEtagService is required to auto-bind bulk resource '" + key + "'.");
        }
        ObjectMapper mapper = context.objectMapper();
        Validator validator = context.validator();
        Supplier<ResourceVersionScope> scopeSupplier = context.versionScopeSupplier();

        BulkDomainResourceAdapter adapter = adapterCache.computeIfAbsent(
                key,
                ignored -> discovered.service().bulkDomainAdapter(mapper, validator, etags, scopeSupplier)
        );
        BulkIdentityCodec<?, ?> codec = discovered.service().resolveBulkIdentityCodec();
        BulkEditableFields editableFields = resolveEditableFields(discovered, mapper);
        Map<String, BulkDomainCommandAdapter> commandAdapters =
                resolveCommandAdapters(discovered, mapper, etags, scopeSupplier);

        BulkDomainCreateAdapter createAdapter = resolveCreateAdapter(discovered, mapper, validator);

        return Optional.of(new BulkResourceBinding(
                key,
                adapter,
                codec,
                editableFields,
                commandAdapters,
                Map.of(),
                createAdapter
        ));
    }

    private Map<String, DiscoveredResource> discoverResources() {
        Map<String, DiscoveredResource> existing = this.discoveredByKey;
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            if (this.discoveredByKey != null) {
                return this.discoveredByKey;
            }
            Map<String, DiscoveredResource> indexed = new LinkedHashMap<>();
            BulkResourceOperationBindings operationBindings = context.operationBindings();
            Set<String> boundResourceKeys = new LinkedHashSet<>();
            if (operationBindings != null) {
                for (BulkOperationBinding binding : operationBindings.bulkOperations()) {
                    boundResourceKeys.add(binding.resourceKey());
                }
            }

            Map<String, AbstractResourceQueryController> controllers =
                    context.beanFactory().getBeansOfType(AbstractResourceQueryController.class, false, false);
            for (AbstractResourceQueryController controller : controllers.values()) {
                Class<?> controllerClass = ClassUtils.getUserClass(controller);
                ApiResource apiResource = AnnotatedElementUtils.findMergedAnnotation(controllerClass, ApiResource.class);
                if (apiResource == null || !StringUtils.hasText(apiResource.resourceKey())) {
                    continue;
                }
                String resourceKey = apiResource.resourceKey().trim();
                AbstractBaseResourceService service = unwrapResourceService(controller.resolveOwnedQueryService());
                if (service == null) {
                    continue;
                }

                BulkResourceOperations declaration =
                        AnnotatedElementUtils.findMergedAnnotation(controllerClass, BulkResourceOperations.class);
                Class<?> createDtoClass = resolveCreateDtoClass(service);
                Class<?> updateDtoClass = resolveUpdateDtoClass(service);
                boolean supportsBulkCreate = hasBulkCreateMethod(controllerClass, operationBindings, resourceKey)
                        || service instanceof BulkDomainCreateAdapter<?>;
                boolean eligible = declaration != null
                        || boundResourceKeys.contains(resourceKey)
                        || hasCollectionBulkMethod(controllerClass)
                        || supportsBulkCreate
                        || (updateDtoClass != null && hasBulkEditableAnnotation(updateDtoClass));
                if (!eligible) {
                    continue;
                }

                DiscoveredResource candidate = new DiscoveredResource(
                        resourceKey, controllerClass, service, declaration, createDtoClass, updateDtoClass, supportsBulkCreate);
                DiscoveredResource previous = indexed.putIfAbsent(resourceKey, candidate);
                if (previous != null) {
                    throw new IllegalStateException(
                            "Duplicate auto-discovered bulk resourceKey '" + resourceKey + "' declared by "
                                    + controllerClass.getName() + " (already declared by "
                                    + previous.controllerClass().getName() + ").");
                }
            }
            Map<String, DiscoveredResource> frozen = Map.copyOf(indexed);
            this.discoveredByKey = frozen;
            return frozen;
        }
    }

    private @Nullable BulkEditableFields resolveEditableFields(DiscoveredResource discovered, ObjectMapper mapper) {
        Set<String> protectedFields = new LinkedHashSet<>();
        if (discovered.declaration() != null) {
            for (String field : discovered.declaration().protectedUpdateFields()) {
                if (StringUtils.hasText(field)) {
                    protectedFields.add(field.trim());
                }
            }
        }

        String updateSourceOpId = resolveUpdateSourceOperationId(discovered);
        OpenApiDocumentService documents = context.openApiDocumentService();
        CanonicalOperationResolver operations = context.operationResolver();

        if (documents != null && operations != null && updateSourceOpId != null) {
            CachedEditableFields cached = editableCache.get(discovered.resourceKey());
            if (cached != null && cached.cacheToken() != null) {
                Object currentToken = documents.groupDocumentCacheToken(cached.group());
                if (cached.cacheToken().equals(currentToken)) {
                    return cached.fields();
                }
            }
            return documents.withSchemaCacheReadLock(() -> {
                CanonicalRequestBodyBinding bodyBinding = operations.requireResourceRequestBody(
                        discovered.resourceKey(), updateSourceOpId, "PUT", mapper.getTypeFactory());
                String group = bodyBinding.operation().group();
                Object token = documents.groupDocumentCacheToken(group);
                CachedEditableFields current = editableCache.get(discovered.resourceKey());
                if (current != null && token != null && token.equals(current.cacheToken())) {
                    return current.fields();
                }
                CanonicalRequestSchema schema = CanonicalOpenApiGroupSnapshot.capture(documents, group)
                        .requireRequestSchema(bodyBinding.operation());
                BulkEditableFields compiled = BulkEditableFields.compile(
                        mapper,
                        bodyBinding.bodyType(),
                        schema.schema(),
                        schema.specVersion(),
                        protectedFields
                );
                Object postCaptureToken = documents.groupDocumentCacheToken(group);
                if (postCaptureToken != null) {
                    editableCache.put(
                            discovered.resourceKey(),
                            new CachedEditableFields(group, postCaptureToken, compiled));
                }
                return compiled;
            });
        }

        if (discovered.updateDtoClass() != null && hasBulkEditableAnnotation(discovered.updateDtoClass())) {
            return fallbackEditableCache.computeIfAbsent(discovered.resourceKey(), ignored -> {
                JavaType updateType = mapper.constructType(discovered.updateDtoClass());
                ObjectNode synthesizedSchema = synthesizeUpdateSchemaV30(mapper, updateType);
                return BulkEditableFields.compile(
                        mapper, updateType, synthesizedSchema, SpecVersion.V30, protectedFields);
            });
        }
        return null;
    }

    private @Nullable String resolveUpdateSourceOperationId(DiscoveredResource discovered) {
        if (discovered.declaration() != null
                && StringUtils.hasText(discovered.declaration().updateSourceOperationId())) {
            return discovered.declaration().updateSourceOperationId().trim();
        }
        BulkResourceOperationBindings operationBindings = context.operationBindings();
        if (operationBindings != null) {
            for (BulkOperationBinding opBinding : operationBindings.bulkOperations()) {
                if (discovered.resourceKey().equals(opBinding.resourceKey())
                        && opBinding.updateSourceOperationId().isPresent()) {
                    return opBinding.updateSourceOperationId().get();
                }
            }
        }
        return null;
    }

    private Map<String, BulkDomainCommandAdapter> resolveCommandAdapters(
            DiscoveredResource discovered,
            ObjectMapper mapper,
            ResourceVersionEtagService etags,
            Supplier<ResourceVersionScope> scopeSupplier
    ) {
        Map<String, BulkDomainCommandAdapter> adapters = new LinkedHashMap<>();
        BulkResourceOperationBindings operationBindings = context.operationBindings();
        if (operationBindings != null) {
            for (BulkOperationBinding opBinding : operationBindings.bulkOperations()) {
                if (discovered.resourceKey().equals(opBinding.resourceKey())
                        && opBinding.mode() == BulkMode.DOMAIN_COMMAND) {
                    adapters.computeIfAbsent(
                            opBinding.confirmationOperationId(),
                            ignored -> discovered.service().bulkDomainCommandAdapter(mapper, etags, scopeSupplier)
                    );
                }
            }
        }
        if (adapters.isEmpty()) {
            for (Method method : discovered.controllerClass().getMethods()) {
                BulkOperation bulkOp = AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class);
                WorkflowAction action = AnnotatedElementUtils.findMergedAnnotation(method, WorkflowAction.class);
                boolean isCommand = (bulkOp != null && bulkOp.mode() == BulkMode.DOMAIN_COMMAND)
                        || (action != null && action.scope() == ActionScope.COLLECTION);
                if (!isCommand) {
                    continue;
                }
                Operation openApiOp = AnnotatedElementUtils.findMergedAnnotation(method, Operation.class);
                String opId = (openApiOp != null && StringUtils.hasText(openApiOp.operationId()))
                        ? openApiOp.operationId().trim()
                        : (action != null && StringUtils.hasText(action.id()) ? action.id().trim() : null);
                if (opId != null) {
                    adapters.computeIfAbsent(
                            opId,
                            ignored -> discovered.service().bulkDomainCommandAdapter(mapper, etags, scopeSupplier)
                    );
                }
            }
        }
        return Map.copyOf(adapters);
    }

    private static @Nullable AbstractBaseResourceService unwrapResourceService(@Nullable Object candidate) {
        if (candidate == null) {
            return null;
        }
        if (candidate instanceof AbstractBaseResourceService service) {
            return service;
        }
        Object singletonTarget = AopProxyUtils.getSingletonTarget(candidate);
        if (singletonTarget instanceof AbstractBaseResourceService service) {
            return service;
        }
        return null;
    }

    private @Nullable BulkDomainCreateAdapter resolveCreateAdapter(
            DiscoveredResource discovered,
            ObjectMapper mapper,
            @Nullable Validator validator
    ) {
        if (!discovered.supportsBulkCreate()) {
            return null;
        }
        return createAdapterCache.computeIfAbsent(discovered.resourceKey(), ignored -> {
            if (discovered.service() instanceof BulkDomainCreateAdapter<?> customAdapter) {
                return customAdapter;
            }
            Class<?> createDtoClass = discovered.createDtoClass();
            if (createDtoClass == null) {
                return null;
            }
            return new DefaultServiceBulkDomainCreateAdapter(
                    discovered.service(), createDtoClass, mapper, validator);
        });
    }

    private static boolean hasBulkCreateMethod(
            Class<?> controllerClass,
            @Nullable BulkResourceOperationBindings operationBindings,
            String resourceKey
    ) {
        if (operationBindings != null) {
            for (BulkOperationBinding opBinding : operationBindings.bulkOperations()) {
                if (resourceKey.equals(opBinding.resourceKey()) && opBinding.mode() == BulkMode.BULK_CREATE) {
                    return true;
                }
            }
        }
        for (Method method : controllerClass.getMethods()) {
            BulkOperation bulkOp = AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class);
            if (bulkOp != null && bulkOp.mode() == BulkMode.BULK_CREATE) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable Class<?> resolveCreateDtoClass(AbstractBaseResourceService service) {
        Class<?> userClass = ClassUtils.getUserClass(service);
        Class<?> resolved = ResolvableType.forClass(userClass)
                .as(AbstractBaseResourceService.class)
                .getGeneric(4)
                .resolve();
        return (resolved == null || resolved == Object.class) ? null : resolved;
    }

    private static final class DefaultServiceBulkDomainCreateAdapter implements BulkDomainCreateAdapter<Object> {

        private final AbstractBaseResourceService service;
        private final Class<?> createDtoClass;
        private final ObjectMapper mapper;
        private final @Nullable Validator validator;

        private DefaultServiceBulkDomainCreateAdapter(
                AbstractBaseResourceService service,
                Class<?> createDtoClass,
                ObjectMapper mapper,
                @Nullable Validator validator
        ) {
            this.service = service;
            this.createDtoClass = createDtoClass;
            this.mapper = mapper;
            this.validator = validator;
        }

        @Override
        public CreateCandidate evaluateCreate(
                int ordinal,
                String clientItemId,
                com.fasterxml.jackson.databind.JsonNode payload,
                ResourceMutationContext mutationContext
        ) {
            Object dto = convertPayload(payload);
            if (validator != null) {
                Set<ConstraintViolation<Object>> violations = validator.validate(dto);
                if (!violations.isEmpty()) {
                    throw new ConstraintViolationException(violations);
                }
            }
            return new CreateCandidate(mapper.valueToTree(dto), null);
        }

        @Override
        public Object create(com.fasterxml.jackson.databind.JsonNode plan, ResourceMutationContext mutationContext) {
            Object dto = convertPayload(plan);
            var saved = service.create(dto);
            return saved == null ? null : saved.id();
        }

        private Object convertPayload(com.fasterxml.jackson.databind.JsonNode node) {
            try {
                return mapper.treeToValue(node, createDtoClass);
            } catch (Exception ex) {
                throw new IllegalArgumentException("Invalid bulk create payload.", ex);
            }
        }
    }

    private static @Nullable Class<?> resolveUpdateDtoClass(AbstractBaseResourceService service) {
        Class<?> userClass = ClassUtils.getUserClass(service);
        Class<?> resolved = ResolvableType.forClass(userClass)
                .as(AbstractBaseResourceService.class)
                .getGeneric(5)
                .resolve();
        return (resolved == null || resolved == Object.class) ? null : resolved;
    }

    private static boolean hasCollectionBulkMethod(Class<?> controllerClass) {
        for (Method method : controllerClass.getMethods()) {
            if (AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class) != null) {
                return true;
            }
            WorkflowAction action = AnnotatedElementUtils.findMergedAnnotation(method, WorkflowAction.class);
            if (action != null && action.scope() == ActionScope.COLLECTION) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasBulkEditableAnnotation(Class<?> dtoType) {
        for (Class<?> type = dtoType; type != null && type != Object.class; type = type.getSuperclass()) {
            for (Field field : type.getDeclaredFields()) {
                if (field.isAnnotationPresent(BulkEditable.class)) {
                    return true;
                }
            }
            for (Method method : type.getDeclaredMethods()) {
                if (method.isAnnotationPresent(BulkEditable.class)) {
                    return true;
                }
            }
            if (type.isRecord()) {
                for (RecordComponent component : type.getRecordComponents()) {
                    if (component.isAnnotationPresent(BulkEditable.class)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Synthesizes a minimal resolved OpenAPI V3.0 object schema for minimal non-springdoc
     * contexts when {@link OpenApiDocumentService} or {@link CanonicalOperationResolver} is absent.
     */
    private static ObjectNode synthesizeUpdateSchemaV30(ObjectMapper mapper, JavaType updateType) {
        ObjectNode root = mapper.createObjectNode();
        root.put("type", "object");
        ObjectNode properties = root.putObject("properties");
        BeanDescription desc = mapper.getDeserializationConfig().introspect(updateType);

        for (BeanPropertyDefinition property : desc.findProperties()) {
            String name = property.getName();
            if (!StringUtils.hasText(name)) {
                continue;
            }
            ObjectNode propSchema = properties.putObject(name);
            Class<?> rawType = property.getRawPrimaryType();
            propSchema.put("type", jsonSchemaType(rawType));

            Field backingField = property.getField() != null && property.getField().getMember() instanceof Field f
                    ? f
                    : recordField(updateType, property);

            boolean readOnly = false;
            boolean nullForbidden = false;
            boolean explicitNullable = false;

            if (backingField != null) {
                readOnly |= isReadOnly(
                        backingField.getAnnotation(Schema.class),
                        backingField.getAnnotation(UISchema.class),
                        backingField.getAnnotation(JsonProperty.class));
                nullForbidden |= backingField.isAnnotationPresent(NotNull.class)
                        || backingField.isAnnotationPresent(NotBlank.class)
                        || backingField.isAnnotationPresent(NotEmpty.class);
                Schema schemaAnn = backingField.getAnnotation(Schema.class);
                if (schemaAnn != null && schemaAnn.nullable()) {
                    explicitNullable = true;
                }
            }

            for (AnnotatedMember member : new AnnotatedMember[]{
                    property.getField(), property.getGetter(), property.getSetter(), property.getConstructorParameter()}) {
                if (member == null) {
                    continue;
                }
                readOnly |= isReadOnly(
                        member.getAnnotation(Schema.class),
                        member.getAnnotation(UISchema.class),
                        member.getAnnotation(JsonProperty.class));
                nullForbidden |= member.hasAnnotation(NotNull.class)
                        || member.hasAnnotation(NotBlank.class)
                        || member.hasAnnotation(NotEmpty.class);
                Schema schemaAnn = member.getAnnotation(Schema.class);
                if (schemaAnn != null && schemaAnn.nullable()) {
                    explicitNullable = true;
                }
            }

            boolean primitive = rawType != null && rawType != void.class && rawType.isPrimitive();
            if (readOnly) {
                propSchema.put("readOnly", true);
            }
            if (explicitNullable && !primitive && !nullForbidden) {
                propSchema.put("nullable", true);
            }
        }
        return root;
    }

    private static boolean isReadOnly(@Nullable Schema schema, @Nullable UISchema ui, @Nullable JsonProperty json) {
        return (schema != null && (schema.hidden() || schema.readOnly()
                || schema.accessMode() == Schema.AccessMode.READ_ONLY))
                || (ui != null && (ui.readOnly() || !ui.editable() || ui.disabled() || ui.hidden() || ui.formHidden()))
                || (json != null && json.access() == JsonProperty.Access.READ_ONLY);
    }

    private static @Nullable Field recordField(JavaType updateType, BeanPropertyDefinition property) {
        if (!updateType.isRecordType() || property.getConstructorParameter() == null) {
            return null;
        }
        var parameter = property.getConstructorParameter();
        if (!(parameter.getOwner().getMember() instanceof Constructor<?> constructor)
                || constructor.getDeclaringClass() != updateType.getRawClass()) {
            return null;
        }
        RecordComponent[] components = updateType.getRawClass().getRecordComponents();
        Class<?>[] canonicalTypes = Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new);
        if (!Arrays.equals(constructor.getParameterTypes(), canonicalTypes)
                || parameter.getIndex() < 0 || parameter.getIndex() >= components.length) {
            return null;
        }
        try {
            return updateType.getRawClass().getDeclaredField(components[parameter.getIndex()].getName());
        } catch (NoSuchFieldException ignored) {
            return null;
        }
    }

    private static String jsonSchemaType(@Nullable Class<?> rawType) {
        if (rawType == null) {
            return "string";
        }
        if (rawType == Boolean.class || rawType == boolean.class) {
            return "boolean";
        }
        if (rawType == Integer.class || rawType == int.class
                || rawType == Long.class || rawType == long.class
                || rawType == Short.class || rawType == short.class
                || rawType == Byte.class || rawType == byte.class
                || rawType == BigInteger.class) {
            return "integer";
        }
        if (rawType == Double.class || rawType == double.class
                || rawType == Float.class || rawType == float.class
                || rawType == BigDecimal.class
                || Number.class.isAssignableFrom(rawType)) {
            return "number";
        }
        if (Collection.class.isAssignableFrom(rawType) || rawType.isArray()) {
            return "array";
        }
        if (Map.class.isAssignableFrom(rawType)) {
            return "object";
        }
        if (CharSequence.class.isAssignableFrom(rawType)
                || rawType.isEnum()
                || rawType == java.util.UUID.class
                || rawType == java.time.LocalDate.class
                || rawType == java.time.LocalDateTime.class
                || rawType == java.time.Instant.class
                || rawType == java.time.OffsetDateTime.class
                || rawType == java.time.ZonedDateTime.class) {
            return "string";
        }
        return "object";
    }
}
