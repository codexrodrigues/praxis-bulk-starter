package org.praxisplatform.bulk.engine;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.praxisplatform.bulk.api.BulkExecutionException;

/**
 * Stateless Base64URL cursor codec for keyset pagination over ordinal columns ({@code v1:<ordinal>}).
 * No secret AES key is required; access authorization is enforced by tenant/resource/actor scope.
 */
public final class KeysetCursorCodec {

    private static final String PREFIX = "v1:";

    private KeysetCursorCodec() {}

    public static String encode(int ordinal) {
        if (ordinal < 0) {
            throw new IllegalArgumentException("ordinal must be non-negative");
        }
        byte[] bytes = (PREFIX + ordinal).getBytes(StandardCharsets.UTF_8);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static Integer decodeNullable(String cursor) {
        if (cursor == null || cursor.isBlank()) {
            return null;
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(cursor.trim());
            String text = new String(decoded, StandardCharsets.UTF_8);
            if (!text.startsWith(PREFIX)) {
                throw BulkExecutionException.badRequest("BULK_INVALID_CURSOR", "Invalid pagination cursor.")
                        .withMessageKey("praxis.bulk.protocol.invalid.cursor");
            }
            int ordinal = Integer.parseInt(text.substring(PREFIX.length()));
            if (ordinal < 0) {
                throw BulkExecutionException.badRequest("BULK_INVALID_CURSOR", "Invalid pagination cursor.")
                        .withMessageKey("praxis.bulk.protocol.invalid.cursor");
            }
            return ordinal;
        } catch (IllegalArgumentException ex) {
            throw BulkExecutionException.badRequest("BULK_INVALID_CURSOR", "Invalid pagination cursor.")
                    .withMessageKey("praxis.bulk.protocol.invalid.cursor");
        }
    }
}
