package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.uischema.bulk.BulkCreateItem;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.command.ResourceCommandMessage;

/**
 * Default PII/LGPD-safe {@link BulkIntentRedactor}: records only operation mode, target count,
 * and sorted field names without ever persisting or exposing raw personal or sensitive input values
 * across {@code redacted_intent_json}, {@code facts_json}, and {@code diagnostics_json}.
 */
public class DefaultBulkIntentRedactor implements BulkIntentRedactor {

    private static final String REDACTED_TOKEN = "[REDACTED]";

    private static final Set<String> SENSITIVE_EXACT_KEYS = Set.of(
            "cpf", "cnpj", "rg", "numrg", "pis", "pasep", "nit", "cnh", "ctps", "passaporte", "passport",
            "titulo", "tituloeleitor", "certidao",
            "nome", "name", "fullname", "nomecompleto", "nomesocial", "sobrenome",
            "mae", "nomemae", "pai", "nomepai", "mother", "father", "filiacao",
            "email", "mail", "telefone", "celular", "fone", "phone", "mobile", "whatsapp", "numtel", "numcel",
            "endereco", "address", "logradouro", "rua", "avenida", "cep", "bairro", "complemento",
            "dtnasc", "datanasc", "datanascimento", "nascimento", "birthdate", "dob",
            "racacor", "corraca", "etnia", "gsanguineo", "gruposanguineo", "tiposanguineo",
            "estadocivil", "religiao", "biometria", "saude", "doenca",
            "banco", "agencia", "conta", "contacorrente", "contabancaria", "pix", "chavepix", "iban", "bankaccount",
            "salario", "remuneracao", "salary",
            "senha", "password", "secret", "token", "credential", "apikey", "authorization",
            "obsdeficiencia", "deficiencia", "cid", "diagnostico", "laudo", "prontuario",
            "payload", "rawpayload", "raw", "body",
            "value", "rejectedvalue", "invalidvalue", "actualvalue", "submittedvalue",
            "inputvalue", "rawvalue", "oldvalue", "newvalue", "valor", "valorinformado", "valorrejeitado"
    );

    private static final Set<String> SENSITIVE_WORDS = Set.of(
            "cpf", "cnpj", "rg", "numrg", "pis", "pasep", "nit", "cnh", "ctps", "passaporte", "passport",
            "certidao", "nome", "name", "sobrenome", "mae", "pai", "mother", "father", "filiacao",
            "email", "mail", "telefone", "celular", "fone", "phone", "mobile", "whatsapp",
            "endereco", "address", "logradouro", "rua", "avenida", "cep", "bairro", "complemento",
            "nasc", "nascimento", "birthdate", "dob",
            "raca", "etnia", "sanguineo", "biometria", "saude", "doenca", "religiao",
            "banco", "agencia", "conta", "pix", "iban", "salario", "remuneracao", "salary",
            "senha", "password", "secret", "token", "credential", "authorization",
            "deficiencia", "cid", "diagnostico", "laudo", "prontuario", "payload"
    );

    private static final Pattern CAMEL_BOUNDARY = Pattern.compile("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])");
    private static final Pattern NON_ALNUM = Pattern.compile("[^a-zA-Z0-9]+");

    private static final Pattern FORMATTED_CPF = Pattern.compile("\\b\\d{3}\\.\\d{3}\\.\\d{3}-\\d{2}\\b");
    private static final Pattern FORMATTED_CNPJ = Pattern.compile("\\b\\d{2}\\.\\d{3}\\.\\d{3}/\\d{4}-\\d{2}\\b");
    private static final Pattern FORMATTED_PIS = Pattern.compile("\\b\\d{3}\\.\\d{5}\\.\\d{2}-\\d\\b");
    private static final Pattern FORMATTED_CEP = Pattern.compile("\\b\\d{5}-\\d{3}\\b");
    private static final Pattern EMAIL_ADDRESS = Pattern.compile(
            "\\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}\\b");
    private static final Pattern PHONE_NUMBER = Pattern.compile(
            "(?:\\+\\d{1,3}[\\s-]?)?\\(?\\d{2,3}\\)?[\\s-]?\\d{4,5}-\\d{4}\\b"
                    + "|(?:\\+\\d{1,3}[\\s-]?)?\\(\\d{2,3}\\)[\\s-]?\\d{8,9}\\b");
    private static final Pattern LABELED_SENSITIVE_VALUE = Pattern.compile(
            "(?i)\\b(cpf|cnpj|pis|pasep|nit|rg|numrg|cnh|ctps|cep|conta|agencia|telefone|celular|fone|dtnasc|datanasc|nascimento)\\s*(?:[:=#-]\\s*|\\s+)(?=[\\w./-]*\\d)[\\w./-]{4,32}\\b");
    private static final Pattern BARE_11_OR_14_DIGITS = Pattern.compile("(?<![\\w-])\\d{11}(?:\\d{3})?(?![\\w-])");

    private final ObjectMapper mapper;

    public DefaultBulkIntentRedactor(ObjectMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper is required");
    }

    @Override
    public JsonNode redactUniform(
            BulkOperationContext context,
            int targetCount,
            List<BulkFieldChange> changes
    ) {
        TreeSet<String> fieldNames = new TreeSet<>();
        if (changes != null) {
            for (BulkFieldChange change : changes) {
                if (change != null && change.field() != null && !change.field().isBlank()) {
                    fieldNames.add(change.field());
                }
            }
        }
        return buildNode(context, targetCount, fieldNames, null);
    }

    @Override
    public JsonNode redactItems(
            BulkOperationContext context,
            List<? extends BulkItemChange<?>> items
    ) {
        TreeSet<String> fieldNames = new TreeSet<>();
        int count = items == null ? 0 : items.size();
        if (items != null) {
            for (BulkItemChange<?> item : items) {
                if (item != null && item.changes() != null) {
                    for (BulkFieldChange change : item.changes()) {
                        if (change != null && change.field() != null && !change.field().isBlank()) {
                            fieldNames.add(change.field());
                        }
                    }
                }
            }
        }
        return buildNode(context, count, fieldNames, null);
    }

    @Override
    public JsonNode redactCommand(
            BulkOperationContext context,
            int targetCount,
            Object parameters
    ) {
        TreeSet<String> paramNames = new TreeSet<>();
        if (parameters != null) {
            JsonNode tree = parameters instanceof JsonNode node ? node : mapper.valueToTree(parameters);
            collectFieldNames(tree, paramNames);
        }
        return buildNode(context, targetCount, paramNames, context.operationId());
    }

    @Override
    public JsonNode redactCreate(
            BulkOperationContext context,
            List<? extends BulkCreateItem<?>> items
    ) {
        TreeSet<String> fieldNames = new TreeSet<>();
        int count = items == null ? 0 : items.size();
        if (items != null) {
            for (BulkCreateItem<?> item : items) {
                if (item != null && item.payload() != null) {
                    JsonNode tree = item.payload() instanceof JsonNode node
                            ? node
                            : mapper.valueToTree(item.payload());
                    collectFieldNames(tree, fieldNames);
                }
            }
        }
        return buildNode(context, count, fieldNames, null);
    }

    @Override
    public JsonNode redactFacts(BulkOperationContext context, JsonNode facts) {
        if (facts == null || facts.isNull()) {
            return null;
        }
        return sanitizeJsonNode(facts);
    }

    @Override
    public List<ResourceCommandMessage> redactDiagnostics(
            BulkOperationContext context,
            List<ResourceCommandMessage> diagnostics
    ) {
        if (diagnostics == null || diagnostics.isEmpty()) {
            return List.of();
        }
        List<ResourceCommandMessage> sanitized = new ArrayList<>(diagnostics.size());
        for (ResourceCommandMessage msg : diagnostics) {
            if (msg == null) {
                continue;
            }
            String safeMessage = scrubText(msg.message());
            String safeTarget = msg.target() == null ? null : scrubText(msg.target());
            Map<String, Object> safeMetadata = sanitizeMetadata(msg.metadata());
            sanitized.add(new ResourceCommandMessage(
                    msg.category(),
                    msg.code(),
                    safeMessage,
                    safeTarget,
                    safeMetadata
            ));
        }
        return List.copyOf(sanitized);
    }

    private void collectFieldNames(JsonNode tree, TreeSet<String> target) {
        if (tree != null && tree.isObject()) {
            tree.fieldNames().forEachRemaining(name -> {
                if (name != null && !name.isBlank()) {
                    target.add(name);
                }
            });
        }
    }

    private JsonNode sanitizeJsonNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isObject()) {
            ObjectNode copy = mapper.createObjectNode();
            boolean hadFields = node.size() > 0;
            node.fields().forEachRemaining(entry -> {
                String key = entry.getKey();
                if (isSensitiveKey(key)) {
                    return;
                }
                JsonNode sanitizedChild = sanitizeJsonNode(entry.getValue());
                if (sanitizedChild != null) {
                    copy.set(key, sanitizedChild);
                }
            });
            if (hadFields && copy.isEmpty()) {
                return null;
            }
            return copy;
        }
        if (node.isArray()) {
            ArrayNode copy = mapper.createArrayNode();
            for (JsonNode element : node) {
                JsonNode sanitizedElement = sanitizeJsonNode(element);
                if (sanitizedElement != null) {
                    copy.add(sanitizedElement);
                }
            }
            return copy;
        }
        if (node.isTextual()) {
            return TextNode.valueOf(scrubText(node.textValue()));
        }
        return node.deepCopy();
    }

    private Map<String, Object> sanitizeMetadata(Map<String, Object> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> safe = new LinkedHashMap<>();
        for (var entry : metadata.entrySet()) {
            String key = entry.getKey();
            if (key == null || isSensitiveKey(key)) {
                continue;
            }
            Object sanitizedValue = sanitizeMetadataValue(entry.getValue());
            if (sanitizedValue != null) {
                safe.put(key, sanitizedValue);
            }
        }
        return Map.copyOf(safe);
    }

    private Object sanitizeMetadataValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String str) {
            return scrubText(str);
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value;
        }
        if (value instanceof JsonNode node) {
            return sanitizeJsonNode(node);
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> nested = new LinkedHashMap<>();
            boolean hadEntries = !map.isEmpty();
            for (var entry : map.entrySet()) {
                if (entry.getKey() == null) {
                    continue;
                }
                String nestedKey = entry.getKey().toString();
                if (isSensitiveKey(nestedKey)) {
                    continue;
                }
                Object cleaned = sanitizeMetadataValue(entry.getValue());
                if (cleaned != null) {
                    nested.put(nestedKey, cleaned);
                }
            }
            return (hadEntries && nested.isEmpty()) ? null : Map.copyOf(nested);
        }
        if (value instanceof Collection<?> collection) {
            List<Object> list = new ArrayList<>(collection.size());
            for (Object item : collection) {
                Object cleaned = sanitizeMetadataValue(item);
                if (cleaned != null) {
                    list.add(cleaned);
                }
            }
            return List.copyOf(list);
        }
        return scrubText(value.toString());
    }

    private static boolean isSensitiveKey(String key) {
        if (key == null || key.isBlank()) {
            return false;
        }
        String normalized = key.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "");
        if (SENSITIVE_EXACT_KEYS.contains(normalized)) {
            return true;
        }
        String splitCamel = CAMEL_BOUNDARY.matcher(key).replaceAll(" ");
        for (String token : NON_ALNUM.split(splitCamel)) {
            if (!token.isEmpty() && SENSITIVE_WORDS.contains(token.toLowerCase(Locale.ROOT))) {
                return true;
            }
        }
        return normalized.contains("cpf")
                || normalized.contains("cnpj")
                || normalized.contains("numrg")
                || normalized.contains("pasep")
                || normalized.contains("email")
                || normalized.contains("telefone")
                || normalized.contains("celular")
                || normalized.contains("whatsapp")
                || normalized.contains("password")
                || normalized.contains("senha")
                || normalized.contains("secret")
                || normalized.contains("token")
                || normalized.contains("contabancaria")
                || normalized.contains("contacorrente")
                || normalized.contains("endereco")
                || normalized.contains("dtnasc")
                || normalized.contains("datanasc")
                || normalized.contains("nascimento")
                || normalized.contains("sanguineo")
                || normalized.contains("racacor")
                || normalized.contains("corraca")
                || normalized.contains("deficiencia");
    }

    private static String scrubText(String text) {
        if (text == null || text.isBlank()) {
            return text;
        }
        String cleaned = FORMATTED_CPF.matcher(text).replaceAll(REDACTED_TOKEN);
        cleaned = FORMATTED_CNPJ.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        cleaned = FORMATTED_PIS.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        cleaned = FORMATTED_CEP.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        cleaned = EMAIL_ADDRESS.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        cleaned = PHONE_NUMBER.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        cleaned = LABELED_SENSITIVE_VALUE.matcher(cleaned).replaceAll("$1=" + REDACTED_TOKEN);
        cleaned = BARE_11_OR_14_DIGITS.matcher(cleaned).replaceAll(REDACTED_TOKEN);
        return cleaned;
    }

    private ObjectNode buildNode(
            BulkOperationContext context,
            int targetCount,
            TreeSet<String> fieldNames,
            String operationId
    ) {
        ObjectNode root = mapper.createObjectNode();
        root.put("mode", context.mode().name());
        root.put("targetCount", targetCount);
        if (operationId != null) {
            root.put("operationId", operationId);
        }
        ArrayNode fields = root.putArray("fields");
        fieldNames.forEach(fields::add);
        return root;
    }
}
