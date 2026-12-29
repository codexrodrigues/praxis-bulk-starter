package org.praxisplatform.bulk.spi;

import org.jspecify.annotations.Nullable;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator.TranslatedFailure;

/**
 * Ordered extension point allowing hosts and domain modules to translate domain-specific
 * exceptions (for example custom-field violations or localized business rule errors) into
 * sanitized bulk diagnostics without subclassing {@code DefaultBulkDiagnosticTranslator} or
 * installing {@code ResponseBodyAdvice} interceptors.
 *
 * <p>Returning {@code null} delegates to subsequent translators (ordered via Spring's
 * {@code AnnotationAwareOrderComparator}) and finally to the built-in translations.</p>
 */
@FunctionalInterface
public interface BulkDomainExceptionTranslator {

    /**
     * Attempts to translate {@code error} into a sanitized bulk diagnostic failure.
     *
     * @param context active bulk operation context
     * @param error throwable thrown during target evaluation or execution
     * @return translated failure, or {@code null} to delegate to the next translator
     */
    @Nullable
    TranslatedFailure translate(BulkOperationContext context, Throwable error);
}
