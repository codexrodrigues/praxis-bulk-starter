package org.praxisplatform.bulk.engine;

import java.util.Locale;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.support.ResourceBundleMessageSource;

/**
 * Thread-safe message resolver backing native localization of bulk proposals, executions, and
 * diagnostic failures.
 *
 * <p>In {@link LocaleMode#REQUEST} (the default), reads the active request locale from
 * {@link LocaleContextHolder#getLocaleContext()} (never {@link LocaleContextHolder#getLocale()},
 * which silently falls back to the JVM default locale) and falls back explicitly to
 * {@code defaultLocale} ({@code praxis.bulk.i18n.default-locale}, defaulting to
 * {@link Locale#ENGLISH}). In {@link LocaleMode#FIXED}, always resolves messages using
 * {@code defaultLocale}, ignoring request {@link LocaleContext} and JVM default locale.</p>
 */
public final class BulkMessageResolver {

    /** Controls how {@link BulkMessageResolver} selects the active locale per message lookup. */
    public enum LocaleMode {
        /** Uses the active {@link LocaleContextHolder#getLocaleContext()} locale, falling back to {@code defaultLocale}. */
        REQUEST,
        /** Always uses {@code defaultLocale}, ignoring request {@link LocaleContext} and JVM default locale. */
        FIXED
    }

    /** Classpath resource bundle basename shipped by {@code praxis-bulk-starter}. */
    public static final String DEFAULT_BASENAME = "messages/praxis-bulk";

    private static final BulkMessageResolver DEFAULTS =
            new BulkMessageResolver(createDefaultMessageSource(), null, Locale.ENGLISH, LocaleMode.REQUEST);

    private final MessageSource bulkMessageSource;
    private final @Nullable MessageSource hostOverrideMessageSource;
    private final Locale defaultLocale;
    private final LocaleMode localeMode;

    /**
     * Creates a resolver backed by {@code bulkMessageSource} and an optional host override using
     * {@link LocaleMode#REQUEST}.
     *
     * @param bulkMessageSource starter message source (must not be {@code null})
     * @param hostOverrideMessageSource optional host-provided {@link MessageSource} checked first
     * @param defaultLocale explicit fallback locale when no request {@link LocaleContext} is active
     */
    public BulkMessageResolver(
            MessageSource bulkMessageSource,
            @Nullable MessageSource hostOverrideMessageSource,
            @Nullable Locale defaultLocale
    ) {
        this(bulkMessageSource, hostOverrideMessageSource, defaultLocale, LocaleMode.REQUEST);
    }

    /**
     * Creates a resolver backed by {@code bulkMessageSource}, an optional host override, and an
     * explicit {@link LocaleMode}.
     *
     * @param bulkMessageSource starter message source (must not be {@code null})
     * @param hostOverrideMessageSource optional host-provided {@link MessageSource} checked first
     * @param defaultLocale explicit fallback/fixed locale (defaults to {@link Locale#ENGLISH})
     * @param localeMode locale resolution mode (defaults to {@link LocaleMode#REQUEST})
     */
    public BulkMessageResolver(
            MessageSource bulkMessageSource,
            @Nullable MessageSource hostOverrideMessageSource,
            @Nullable Locale defaultLocale,
            @Nullable LocaleMode localeMode
    ) {
        this.bulkMessageSource = Objects.requireNonNull(bulkMessageSource, "bulkMessageSource is required");
        this.hostOverrideMessageSource = hostOverrideMessageSource == bulkMessageSource
                ? null
                : hostOverrideMessageSource;
        this.defaultLocale = defaultLocale == null ? Locale.ENGLISH : defaultLocale;
        this.localeMode = localeMode == null ? LocaleMode.REQUEST : localeMode;
    }

    /** Returns a shared default resolver configured for {@link Locale#ENGLISH}. */
    public static BulkMessageResolver defaults() {
        return DEFAULTS;
    }

    /**
     * Creates the canonical UTF-8 {@link ResourceBundleMessageSource} pointing at
     * {@value #DEFAULT_BASENAME} with {@code fallbackToSystemLocale = false}.
     */
    public static MessageSource createDefaultMessageSource() {
        ResourceBundleMessageSource source = new ResourceBundleMessageSource();
        source.setBasename(DEFAULT_BASENAME);
        source.setDefaultEncoding("UTF-8");
        source.setFallbackToSystemLocale(false);
        source.setUseCodeAsDefaultMessage(false);
        return source;
    }

    /** Returns the explicit fallback locale used when no {@link LocaleContext} is bound or when {@link LocaleMode#FIXED} is active. */
    public Locale defaultLocale() {
        return defaultLocale;
    }

    /** Returns the configured locale resolution mode. */
    public LocaleMode localeMode() {
        return localeMode;
    }

    /** Resolves the active locale according to {@link #localeMode()}. */
    public Locale resolveLocale() {
        if (localeMode == LocaleMode.FIXED) {
            return defaultLocale;
        }
        LocaleContext context = LocaleContextHolder.getLocaleContext();
        if (context != null && context.getLocale() != null) {
            return context.getLocale();
        }
        return defaultLocale;
    }

    /**
     * Resolves a localized message key without arguments.
     *
     * @param code message key
     * @param fallback fallback text returned if the key is missing from all sources
     * @return localized message
     */
    public String resolve(String code, String fallback) {
        return resolve(code, null, fallback);
    }

    /**
     * Resolves a localized message key with optional {@link java.text.MessageFormat} arguments.
     *
     * @param code message key
     * @param args optional message arguments
     * @param fallback fallback text returned if the key is missing from all sources
     * @return localized message
     */
    public String resolve(String code, @Nullable Object[] args, String fallback) {
        Locale locale = resolveLocale();
        if (hostOverrideMessageSource != null) {
            String hostResolved = hostOverrideMessageSource.getMessage(code, args, null, locale);
            if (hostResolved != null && !hostResolved.isBlank() && !hostResolved.equals(code)) {
                return hostResolved;
            }
        }
        String resolved = bulkMessageSource.getMessage(code, args, fallback, locale);
        return (resolved == null || resolved.isBlank()) ? fallback : resolved;
    }

    /**
     * Formats the canonical blocked-targets summary message for a bulk proposal.
     *
     * @param blockedCount number of blocked targets
     * @param targetCount total number of evaluated targets
     * @return localized summary sentence
     */
    public String resolveBlockedTargetsSummary(long blockedCount, long targetCount) {
        if (blockedCount == 1L && targetCount == 1L) {
            return resolve(
                    "praxis.bulk.proposal.summary.blocked.single",
                    "1 of 1 selected target failed evaluation.");
        }
        if (blockedCount == 1L && targetCount > 1L) {
            return resolve(
                    "praxis.bulk.proposal.summary.blocked.oneOfMany",
                    new Object[]{targetCount},
                    "1 of " + targetCount + " selected targets failed evaluation.");
        }
        return resolve(
                "praxis.bulk.proposal.summary.blocked",
                new Object[]{blockedCount, targetCount},
                blockedCount + " of " + targetCount + " selected targets failed evaluation.");
    }
}
