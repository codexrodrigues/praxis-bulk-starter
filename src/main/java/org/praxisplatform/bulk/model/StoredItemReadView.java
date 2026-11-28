package org.praxisplatform.bulk.model;

import com.fasterxml.jackson.databind.JsonNode;

/** Read-authorization projection exposing only target identity and captured public/scope facts. */
public record StoredItemReadView(
        String targetWireId,
        WireIdType targetWireIdType,
        JsonNode facts
) {}
