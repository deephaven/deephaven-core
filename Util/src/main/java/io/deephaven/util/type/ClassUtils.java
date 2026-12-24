//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.util.type;

import org.jetbrains.annotations.NotNull;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Set;
import java.util.UUID;

public class ClassUtils {
    /**
     * Gets the specified className, and if it is assignable from the expectedType returns it. Otherwise throws a
     * RuntimeException.
     *
     * @param className the class we would like to retrieve
     * @param expectedType the type of class we expect className to be
     * @param <T> expectedType
     * @return the Class object for className
     */
    @NotNull
    static public <T> Class<? extends T> checkedClassForName(final String className, final Class<T> expectedType) {
        Class<?> resultClass;
        try {
            resultClass = Class.forName(className);
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("Could not find class: " + className, e);
        }

        if (!expectedType.isAssignableFrom(resultClass)) {
            throw new RuntimeException("Invalid session class, " + resultClass.getCanonicalName()
                    + ", does not implement " + expectedType.getCanonicalName());
        }

        // noinspection unchecked
        return (Class<? extends T>) resultClass;
    }

    // Exact classes: BigInteger and BigDecimal are not final, and a subclass may be mutable.
    private static final Set<Class<?>> JVM_IMMUTABLE_TYPES = Set.of(
            String.class, BigInteger.class, BigDecimal.class, UUID.class,
            Instant.class, ZonedDateTime.class, OffsetDateTime.class, OffsetTime.class,
            LocalDate.class, LocalTime.class, LocalDateTime.class,
            Duration.class, Period.class, Year.class, YearMonth.class, MonthDay.class,
            DayOfWeek.class, Month.class);

    /**
     * Whether instances of {@code type} are immutable JDK values: the boxed primitives, {@link String},
     * {@link BigInteger}, {@link BigDecimal}, {@link UUID}, the {@code java.time} value types, and any {@link ZoneId}.
     *
     * @param type the runtime class of a value
     * @return true if every instance of {@code type} is immutable
     */
    public static boolean isJvmImmutableType(@NotNull final Class<?> type) {
        // ZoneId's only subclasses are the JDK's ZoneOffset and the package-private ZoneRegion, both immutable.
        return TypeUtils.isBoxedType(type) || JVM_IMMUTABLE_TYPES.contains(type)
                || ZoneId.class.isAssignableFrom(type);
    }
}
