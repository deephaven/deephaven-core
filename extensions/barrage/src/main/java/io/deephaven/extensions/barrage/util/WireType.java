//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import io.deephaven.util.type.TypeUtils;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The Arrow type a column is sent as, including the children of a {@code Union} or a {@code Map}, for use with
 * {@link BarrageSchemaBuilder#putColumn(String, WireType)}.
 * <p>
 * A wire type built from a Java class ({@link #of(Class)}, {@link #of(Class, ArrowType)}, and the class overloads of
 * {@link #denseUnion(Class[])}, {@link #sparseUnion(Class[])}, and {@link #map(Class, Class)}) records the class. The
 * class matters only inside a {@code Union} or a {@code Map}: the server picks the writer for a union branch, a map
 * key, or a map value from the child's {@code deephaven:type} metadata, or from the Arrow type's default Java class
 * when the metadata is absent, and sends a union value to the first branch whose class accepts the value. The builder
 * therefore adds {@code deephaven:type} to a child whose class differs from the Arrow type's default. At the top level,
 * the column's own Java type decides what is written, so a top-level wire type carries no class metadata.
 * <p>
 * The builder sets every child's nullability: union branches and map values are nullable, and map keys and the map's
 * {@code entries} struct are not. A caller who needs other flags builds the field by hand and calls
 * {@link BarrageSchemaBuilder#putField(Field)}.
 * <p>
 * Instances are immutable.
 */
public final class WireType {

    private enum Kind {
        /** A type with no children the builder generates: a scalar, a list from a Java array or vector class. */
        LEAF, UNION, MAP
    }

    private static final String DH_TYPE_KEY = BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG;

    private final Kind kind;

    /** For {@link Kind#LEAF}: the Arrow type and children, with an empty name and no metadata. */
    @Nullable
    private final Field template;

    /** For {@link Kind#LEAF}: the Java class the wire type was built from, or {@code null} for the Arrow default. */
    @Nullable
    private final Class<?> javaType;

    /** For {@link Kind#LEAF}: whether the caller paired {@link #javaType} with an explicit Arrow type. */
    private final boolean explicitPairing;

    /** For {@link Kind#UNION}: the union mode. */
    @Nullable
    private final UnionMode unionMode;

    /** For {@link Kind#UNION}: the branches; for {@link Kind#MAP}: the key and the value. */
    private final List<WireType> children;

    /** For {@link Kind#MAP}: whether the map's keys are sorted. */
    private final boolean sortedKeys;

    /** The union branch name chosen by {@link #withName(String)}, or {@code null} for the generated name. */
    @Nullable
    private final String name;

    private WireType(
            @NotNull final Kind kind,
            @Nullable final Field template,
            @Nullable final Class<?> javaType,
            final boolean explicitPairing,
            @Nullable final UnionMode unionMode,
            @NotNull final List<WireType> children,
            final boolean sortedKeys,
            @Nullable final String name) {
        this.kind = kind;
        this.template = template;
        this.javaType = javaType;
        this.explicitPairing = explicitPairing;
        this.unionMode = unionMode;
        this.children = children;
        this.sortedKeys = sortedKeys;
        this.name = name;
    }

    // region factories

    /**
     * A scalar Arrow type. Inside a {@code Union} or a {@code Map}, the server writes the child as the Arrow type's
     * default Java class ({@code Int(32)} as {@code Integer}, {@code Utf8} as {@code String}, and so on).
     *
     * @param type the Arrow type; not a type that needs children, such as a list, a union, or a map
     * @return the wire type
     * @throws IllegalArgumentException if {@code type} needs children or is run-end encoded
     */
    public static WireType of(@NotNull final ArrowType type) {
        checkScalar(type);
        return leaf(scalarTemplate(type), null, false);
    }

    /**
     * The Arrow type Deephaven sends by default for {@code javaType}, the same mapping a default export uses: for
     * example {@code Utf8} for {@code String}, {@code Timestamp(NANOSECOND, "UTC")} for {@code Instant}, and a
     * {@code List} for an array or a {@code Vector}. A class with no specific mapping is sent as {@code Utf8}, through
     * {@code toString()}.
     *
     * @param javaType the Java class
     * @return the wire type
     */
    public static WireType of(@NotNull final Class<?> javaType) {
        Objects.requireNonNull(javaType, "javaType");
        final Class<?> componentType = javaType.isArray() ? javaType.getComponentType() : null;
        final Field template = BarrageUtil.defaultField("", javaType, componentType, Collections.emptyMap());
        return leaf(template, javaType, false);
    }

    /**
     * An explicit pairing of a Java class with a scalar Arrow type, for a union branch, a map key, or a map value whose
     * values are of {@code javaType} but are sent as {@code type}; for example {@code ZonedDateTime} values sent as
     * {@code Timestamp(NANOSECOND, "America/New_York")}. The child always carries {@code deephaven:type}. At the top
     * level the pairing is rejected: the column's own type is what gets sent there, so use
     * {@link BarrageSchemaBuilder#putColumn(String, ArrowType)}.
     *
     * @param javaType the Java class of the values
     * @param type the Arrow type the values are sent as; not a type that needs children
     * @return the wire type
     * @throws IllegalArgumentException if {@code type} needs children or is run-end encoded
     */
    public static WireType of(@NotNull final Class<?> javaType, @NotNull final ArrowType type) {
        Objects.requireNonNull(javaType, "javaType");
        checkScalar(type);
        return leaf(scalarTemplate(type), javaType, true);
    }

    /**
     * The wire type of an existing Arrow field: the field's type and children, with the children's metadata. The
     * field's own name, nullability, and metadata are not kept. Intended for callers that already hold an Arrow field,
     * such as a field read from a pyarrow schema.
     *
     * @param field the field; not run-end or dictionary encoded (use {@link BarrageSchemaBuilder#putField(Field)} for
     *        an encoded field)
     * @return the wire type
     * @throws IllegalArgumentException if {@code field} is run-end or dictionary encoded
     */
    public static WireType of(@NotNull final Field field) {
        Objects.requireNonNull(field, "field");
        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded || field.getDictionary() != null) {
            throw new IllegalArgumentException("Field " + field.getName() + " is run-end or dictionary encoded; "
                    + "use BarrageSchemaBuilder.putField to set the wire type and the encoding together");
        }
        final Field template = new Field("",
                new FieldType(true, field.getType(), null, Collections.emptyMap()),
                field.getChildren());
        return leaf(template, null, false);
    }

    /**
     * A dense union with one branch per class, in order; each branch is {@link #of(Class)}.
     *
     * @param branches the branch classes, in selection order
     * @return the wire type
     * @throws IllegalArgumentException if there are no branches, or an earlier branch accepts every value of a later
     *         branch
     * @see #denseUnion(WireType...)
     */
    public static WireType denseUnion(@NotNull final Class<?>... branches) {
        return union(UnionMode.Dense, ofClasses(branches));
    }

    /**
     * A dense union of {@code branches}. The server sends each value to the first branch whose Java class accepts the
     * value, and a {@code null} to the first branch. A branch whose class is the same as, or a subclass of, an earlier
     * branch's class could never be chosen, and is rejected. Branch type ids are 0 through {@code n - 1}, in order.
     * Branch names are generated from the Arrow types ({@code utf8}, {@code float64}, {@code int32}, ...) unless set
     * with {@link #withName(String)}.
     *
     * @param branches the branches, in selection order
     * @return the wire type
     * @throws IllegalArgumentException if there are no branches, or an earlier branch accepts every value of a later
     *         branch
     */
    public static WireType denseUnion(@NotNull final WireType... branches) {
        return union(UnionMode.Dense, Arrays.asList(branches));
    }

    /**
     * A sparse union with one branch per class, in order; each branch is {@link #of(Class)}.
     *
     * @param branches the branch classes, in selection order
     * @return the wire type
     * @throws IllegalArgumentException as for {@link #denseUnion(WireType...)}
     */
    public static WireType sparseUnion(@NotNull final Class<?>... branches) {
        return union(UnionMode.Sparse, ofClasses(branches));
    }

    /**
     * A sparse union of {@code branches}; branch selection and naming are as for {@link #denseUnion(WireType...)}.
     *
     * @param branches the branches, in selection order
     * @return the wire type
     * @throws IllegalArgumentException as for {@link #denseUnion(WireType...)}
     */
    public static WireType sparseUnion(@NotNull final WireType... branches) {
        return union(UnionMode.Sparse, Arrays.asList(branches));
    }

    /**
     * A map from {@code key} values to {@code value} values; the key is {@link #of(Class) of(key)} and the value is
     * {@link #of(Class) of(value)}.
     *
     * @param key the key class
     * @param value the value class
     * @return the wire type
     */
    public static WireType map(@NotNull final Class<?> key, @NotNull final Class<?> value) {
        return map(of(key), of(value));
    }

    /**
     * A map from {@code key} to {@code value}, with unsorted keys. The Arrow layout is a {@code Map} field holding an
     * {@code entries} struct with a non-nullable {@code key} child and a nullable {@code value} child.
     *
     * @param key the key wire type; may not carry a name
     * @param value the value wire type; may not carry a name
     * @return the wire type
     * @throws IllegalArgumentException if {@code key} or {@code value} carries a name set by {@link #withName(String)}
     */
    public static WireType map(@NotNull final WireType key, @NotNull final WireType value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        if (key.name != null || value.name != null) {
            throw new IllegalArgumentException(
                    "Map keys and values have the fixed Arrow names key and value; withName applies to union branches");
        }
        return new WireType(Kind.MAP, null, null, false, null, List.of(key, value), false, null);
    }

    // endregion factories

    /**
     * Returns a copy of this map wire type whose keys are sorted ({@code ArrowType.Map(true)}).
     *
     * @return the copy
     * @throws IllegalStateException if the wire type is not a map
     */
    public WireType withSortedKeys() {
        if (kind != Kind.MAP) {
            throw new IllegalStateException("withSortedKeys applies to a map wire type, not " + this);
        }
        return new WireType(kind, template, javaType, explicitPairing, unionMode, children, true, name);
    }

    /**
     * Returns a copy of this wire type with {@code branchName} as the field name the wire type takes as a union branch,
     * in place of the generated name. Branch names do not affect which branch a value is sent to, but clients see the
     * names. A named wire type is accepted only as a union branch.
     *
     * @param branchName the branch field name
     * @return the copy
     */
    public WireType withName(@NotNull final String branchName) {
        Objects.requireNonNull(branchName, "branchName");
        return new WireType(kind, template, javaType, explicitPairing, unionMode, children, sortedKeys, branchName);
    }

    // region package-private accessors for BarrageSchemaBuilder

    /** The name set by {@link #withName(String)}, or {@code null}. */
    @Nullable
    String name() {
        return name;
    }

    /** Whether the wire type pairs a Java class with an explicit Arrow type. */
    boolean isExplicitPairing() {
        return explicitPairing;
    }

    /**
     * Returns the top-level field for column {@code columnName}: nullable, with no metadata of its own.
     *
     * @param columnName the column name
     * @return the field
     */
    Field toColumnField(@NotNull final String columnName) {
        return toField(columnName, true, false);
    }

    // endregion package-private accessors for BarrageSchemaBuilder

    @Override
    public String toString() {
        final StringBuilder out = new StringBuilder("WireType{");
        switch (kind) {
            case LEAF:
                // noinspection DataFlowIssue
                out.append(template.getType());
                if (!template.getChildren().isEmpty()) {
                    out.append(template.getChildren().stream()
                            .map(child -> child.getType().toString())
                            .collect(Collectors.joining(", ", "<", ">")));
                }
                if (javaType != null) {
                    out.append(" from ").append(javaType.getName());
                }
                break;
            case UNION:
                out.append(unionMode).append("Union").append(children);
                break;
            case MAP:
                out.append(sortedKeys ? "SortedMap" : "Map").append(children);
                break;
        }
        if (name != null) {
            out.append(" named ").append(name);
        }
        return out.append('}').toString();
    }

    // region internals

    private static WireType leaf(
            @NotNull final Field template,
            @Nullable final Class<?> javaType,
            final boolean explicitPairing) {
        return new WireType(Kind.LEAF, template, javaType, explicitPairing, null, List.of(), false, null);
    }

    private static Field scalarTemplate(@NotNull final ArrowType type) {
        return new Field("", new FieldType(true, type, null, Collections.emptyMap()), Collections.emptyList());
    }

    private static void checkScalar(@NotNull final ArrowType type) {
        Objects.requireNonNull(type, "type");
        if (type.getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            throw new IllegalArgumentException(
                    "RunEndEncoded is an encoding, not a wire type; use BarrageSchemaBuilder.putEncoding");
        }
        if (type.isComplex()) {
            throw new IllegalArgumentException("Arrow type " + type + " needs children; use WireType.of(Class) for "
                    + "a list, denseUnion or sparseUnion for a union, or map for a map");
        }
    }

    private static List<WireType> ofClasses(@NotNull final Class<?>[] classes) {
        final List<WireType> result = new ArrayList<>(classes.length);
        for (final Class<?> javaType : classes) {
            result.add(of(javaType));
        }
        return result;
    }

    private static WireType union(@NotNull final UnionMode mode, @NotNull final List<WireType> branches) {
        if (branches.isEmpty()) {
            throw new IllegalArgumentException("A union needs at least one branch");
        }
        for (int ii = 0; ii < branches.size(); ++ii) {
            Objects.requireNonNull(branches.get(ii), "branch " + ii);
        }
        final List<Class<?>> classes = branches.stream().map(WireType::branchClass).collect(Collectors.toList());
        for (int later = 1; later < classes.size(); ++later) {
            for (int earlier = 0; earlier < later; ++earlier) {
                if (classes.get(earlier).isAssignableFrom(classes.get(later))) {
                    throw new IllegalArgumentException("Union branch " + later + " (" + classes.get(later).getName()
                            + ") can never be chosen: branch " + earlier + " (" + classes.get(earlier).getName()
                            + ") comes first and accepts every value branch " + later + " would. Values go to the "
                            + "first branch whose class accepts them; put the narrower branch first.");
                }
            }
        }
        final WireType union = new WireType(Kind.UNION, null, null, false, mode, List.copyOf(branches), false, null);
        // fail now, rather than at build, when two branches share a name set by withName
        union.branchNames();
        return union;
    }

    /**
     * Returns the boxed Java class the server matches values against when the wire type is a union branch.
     */
    private Class<?> branchClass() {
        switch (kind) {
            case LEAF:
                if (javaType != null) {
                    return TypeUtils.getBoxedType(javaType);
                }
                // noinspection DataFlowIssue
                return TypeUtils.getBoxedType(BarrageUtil.getDefaultType(template).type());
            case MAP:
                return Map.class;
            case UNION:
            default:
                return Object.class;
        }
    }

    /**
     * Returns the field for this wire type.
     *
     * @param fieldName the field name
     * @param nullable whether the field is nullable
     * @param asChild whether the field is a union branch or a map key or value, where {@code deephaven:type} picks the
     *        writer
     */
    private Field toField(@NotNull final String fieldName, final boolean nullable, final boolean asChild) {
        switch (kind) {
            case LEAF: {
                final Map<String, String> metadata = asChild && needsTypeMetadata()
                        // noinspection DataFlowIssue
                        ? Map.of(DH_TYPE_KEY, javaType.getCanonicalName())
                        : Collections.emptyMap();
                // noinspection DataFlowIssue
                return new Field(fieldName,
                        new FieldType(nullable, template.getType(), null, metadata),
                        template.getChildren());
            }
            case UNION: {
                final List<String> names = branchNames();
                final List<Field> branchFields = new ArrayList<>(children.size());
                final int[] typeIds = new int[children.size()];
                for (int ii = 0; ii < children.size(); ++ii) {
                    branchFields.add(children.get(ii).toField(names.get(ii), true, true));
                    typeIds[ii] = ii;
                }
                // noinspection DataFlowIssue
                return new Field(fieldName,
                        new FieldType(nullable, new ArrowType.Union(unionMode, typeIds), null),
                        branchFields);
            }
            case MAP: {
                final Field key = children.get(0).toField("key", false, true);
                final Field value = children.get(1).toField("value", true, true);
                final Field entries = new Field("entries",
                        new FieldType(false, ArrowType.Struct.INSTANCE, null),
                        List.of(key, value));
                return new Field(fieldName,
                        new FieldType(nullable, new ArrowType.Map(sortedKeys), null),
                        List.of(entries));
            }
            default:
                throw new IllegalStateException("Unexpected kind " + kind);
        }
    }

    /**
     * Whether a union branch, map key, or map value of this wire type needs {@code deephaven:type} for the server to
     * pick the right writer: always for an explicit pairing, and otherwise when the Arrow type's default Java class is
     * not the class the wire type was built from.
     */
    private boolean needsTypeMetadata() {
        if (javaType == null) {
            return false;
        }
        if (explicitPairing) {
            return true;
        }
        // noinspection DataFlowIssue
        final Class<?> defaultClass = BarrageUtil.getDefaultType(template).type();
        return TypeUtils.getBoxedType(defaultClass) != TypeUtils.getBoxedType(javaType);
    }

    /**
     * Returns one field name per union branch: the name set by {@link #withName(String)}, or a name generated from the
     * branch's Arrow type, suffixed with {@code _1}, {@code _2}, ... when the name is already taken.
     */
    private List<String> branchNames() {
        final Set<String> taken = new HashSet<>();
        for (final WireType branch : children) {
            if (branch.name != null && !taken.add(branch.name)) {
                throw new IllegalArgumentException("Two union branches are named " + branch.name);
            }
        }
        final List<String> names = new ArrayList<>(children.size());
        for (final WireType branch : children) {
            if (branch.name != null) {
                names.add(branch.name);
                continue;
            }
            final String base = branch.generatedName();
            String candidate = base;
            for (int suffix = 1; taken.contains(candidate); ++suffix) {
                candidate = base + "_" + suffix;
            }
            taken.add(candidate);
            names.add(candidate);
        }
        return names;
    }

    private String generatedName() {
        switch (kind) {
            case UNION:
                return "union";
            case MAP:
                return "map";
            case LEAF:
            default:
                // noinspection DataFlowIssue
                return arrowTypeName(template.getType());
        }
    }

    private static String arrowTypeName(@NotNull final ArrowType type) {
        switch (type.getTypeID()) {
            case Int: {
                final ArrowType.Int intType = (ArrowType.Int) type;
                return (intType.getIsSigned() ? "int" : "uint") + intType.getBitWidth();
            }
            case FloatingPoint: {
                final FloatingPointPrecision precision = ((ArrowType.FloatingPoint) type).getPrecision();
                switch (precision) {
                    case HALF:
                        return "float16";
                    case SINGLE:
                        return "float32";
                    case DOUBLE:
                    default:
                        return "float64";
                }
            }
            case FixedSizeBinary:
                return "fixed_size_binary";
            case FixedSizeList:
                return "fixed_size_list";
            case ListView:
                return "list_view";
            default:
                return type.getTypeID().name().toLowerCase(Locale.ROOT);
        }
    }

    // endregion internals
}
