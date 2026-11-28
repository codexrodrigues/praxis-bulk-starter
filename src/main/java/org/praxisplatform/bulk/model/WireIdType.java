package org.praxisplatform.bulk.model;

/** Supported JSON wire identity types matching BulkProposalItemResult and BulkItemResult contracts. */
public enum WireIdType {
    STRING,
    INTEGER;

    public static WireIdType fromWire(Object wireId) {
        if (wireId instanceof String text) {
            if (text.isEmpty()) {
                throw new IllegalArgumentException("Wire ID string must not be empty");
            }
            return STRING;
        }
        if (wireId instanceof Integer) {
            return INTEGER;
        }
        throw new IllegalArgumentException("Unsupported bulk wire identity type: "
                + (wireId == null ? "null" : wireId.getClass().getName()));
    }

    public Object toWireObject(String serializedValue) {
        return switch (this) {
            case STRING -> serializedValue;
            case INTEGER -> Integer.valueOf(serializedValue);
        };
    }

    public static String serializeWire(Object wireId) {
        fromWire(wireId);
        return wireId.toString();
    }
}
