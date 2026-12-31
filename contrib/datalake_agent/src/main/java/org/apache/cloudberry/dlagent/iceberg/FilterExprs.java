/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cloudberry.dlagent.iceberg;

import org.apache.cloudberry.dlagent.error.AgentException;
import com.google.protobuf.ByteString;
import org.apache.cloudberry.dlagent.proto.Decimal;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.TypedValue;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionVisitors;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Between the contract's FilterExpr (fragment.proto) and Iceberg expressions.
 *
 * Strict in what it takes: an operator with the wrong number of children or
 * literals, a field id the schema does not have, or a literal of a type the
 * column cannot hold is refused, not guessed at.  So is a literal the column's
 * type holds only as another value -- an int out of range, a double that a
 * float rounds -- as converting it would change the predicate.  Pruning on a
 * misread predicate would drop files the scan needs, and the residual recheck
 * on the client cannot bring back a file that was never scanned.
 */
final class FilterExprs {
    /**
     * The most levels a request's filter may be nested, a single predicate
     * being one.  The residual a FragmentBatch carries sits one message
     * level deeper there than the filter does in its request, so a filter
     * near protobuf's limit of 100 levels would parse at the agent and its
     * batch not at the client; this leaves room for that and for the
     * literals.
     */
    static final int MAX_FILTER_DEPTH = 64;
    /** The most FilterExpr nodes a request's filter may have; the literals of an IN are not nodes. */
    static final int MAX_FILTER_NODES = 10_000;

    FilterExpr toProto(Expression expression, Schema schema) {
        if (expression == null) {
            throw AgentException.invalidArgument("filter expression is required");
        }
        return ExpressionVisitors.visit(expression, new ToProtoVisitor(schema));
    }

    /** The request's filter, refused when it is deeper or larger than the limits above. */
    Expression fromProto(FilterExpr expression, Schema schema) {
        if (expression != null) {
            requireWithinLimits(expression, 1, new int[1]);
        }
        return expressionOf(expression, schema);
    }

    /*
     * INVALID_ARGUMENT for a filter nested more than MAX_FILTER_DEPTH levels
     * or of more than MAX_FILTER_NODES nodes.  The walk goes no deeper than
     * one level past the limit and visits no more than one node past it, so
     * it cannot overflow the stack, whatever it is given: a message built in
     * this process has no parser's limit on its depth.
     */
    private static void requireWithinLimits(FilterExpr expression, int depth, int[] nodes) {
        if (depth > MAX_FILTER_DEPTH) {
            throw AgentException.invalidArgument("the filter is nested more than " + MAX_FILTER_DEPTH
                    + " levels deep, the most the agent takes");
        }
        if (++nodes[0] > MAX_FILTER_NODES) {
            throw AgentException.invalidArgument("the filter has more than " + MAX_FILTER_NODES
                    + " expressions, the most the agent takes; the literals of an IN do not count");
        }
        for (FilterExpr child : expression.getChildrenList()) {
            requireWithinLimits(child, depth + 1, nodes);
        }
    }

    private Expression expressionOf(FilterExpr expression, Schema schema) {
        if (expression == null || expression.getOp() == FilterExpr.Op.OP_UNSPECIFIED) {
            throw AgentException.invalidArgument("filter operator is required");
        }
        if (!expression.getUnknownFields().asMap().isEmpty()) {
            throw AgentException.invalidArgument("filter expression contains unknown wire fields");
        }
        return switch (expression.getOp()) {
            case AND -> combine(expression, schema, true);
            case OR -> combine(expression, schema, false);
            case NOT -> {
                requireArity(expression, 1, 0);
                yield Expressions.not(expressionOf(expression.getChildren(0), schema));
            }
            case IS_NULL, NOT_NULL -> unary(expression, schema);
            case EQ, NEQ, GT, GTE, LT, LTE -> literal(expression, schema);
            case IN, NOT_IN -> set(expression, schema);
            case OP_UNSPECIFIED, UNRECOGNIZED ->
                    throw AgentException.invalidArgument("unsupported filter operator: " + expression.getOp());
        };
    }

    private Expression combine(FilterExpr expression, Schema schema, boolean and) {
        if (expression.getChildrenCount() < 2 || expression.getLiteralsCount() != 0) {
            throw AgentException.invalidArgument(expression.getOp() + " requires at least two children");
        }
        List<Expression> operands = new ArrayList<>(expression.getChildrenCount());
        for (FilterExpr child : expression.getChildrenList()) {
            operands.add(expressionOf(child, schema));
        }
        return balanced(operands, 0, operands.size(), and);
    }

    /*
     * Iceberg's And and Or take two operands.  Folded in halves, n of them
     * are ceil(log2 n) levels deep; folded one after another they would be n,
     * and Iceberg's visitors, which bind, evaluate and print an expression,
     * recurse once a level.
     */
    private static Expression balanced(List<Expression> operands, int from, int to, boolean and) {
        if (to - from == 1) {
            return operands.get(from);
        }
        int middle = (from + to) >>> 1;
        Expression left = balanced(operands, from, middle, and);
        Expression right = balanced(operands, middle, to, and);
        return and ? Expressions.and(left, right) : Expressions.or(left, right);
    }

    private Expression unary(FilterExpr expression, Schema schema) {
        requireArity(expression, 0, 0);
        String name = columnName(schema, expression.getFieldId());
        return expression.getOp() == FilterExpr.Op.IS_NULL
                ? Expressions.isNull(name) : Expressions.notNull(name);
    }

    private Expression literal(FilterExpr expression, Schema schema) {
        requireArity(expression, 0, 1);
        Types.NestedField field = field(schema, expression.getFieldId());
        Object value = value(expression.getLiterals(0), field.type());
        return Expressions.predicate(operation(expression.getOp()),
                columnName(schema, expression.getFieldId()), value);
    }

    private Expression set(FilterExpr expression, Schema schema) {
        if (expression.getChildrenCount() != 0 || expression.getLiteralsCount() == 0) {
            throw AgentException.invalidArgument(expression.getOp() + " requires at least one literal");
        }
        Types.NestedField field = field(schema, expression.getFieldId());
        List<Object> values = expression.getLiteralsList().stream()
                .map(item -> value(item, field.type())).toList();
        return Expressions.predicate(operation(expression.getOp()),
                columnName(schema, expression.getFieldId()), values);
    }

    private static void requireArity(FilterExpr expression, int children, int literals) {
        if (expression.getChildrenCount() != children || expression.getLiteralsCount() != literals) {
            throw AgentException.invalidArgument(expression.getOp() + " has invalid child/literal arity");
        }
    }

    private static Types.NestedField field(Schema schema, int fieldId) {
        Types.NestedField field = schema.findField(fieldId);
        if (field == null) {
            throw AgentException.invalidArgument("unknown filter field id: " + fieldId);
        }
        return field;
    }

    /*
     * The name a predicate on the field is built with: its full path, such as
     * "payload.id", which is what Iceberg binds by.  The field's own name is
     * only the last part of that path, and would bind to a top-level column
     * of the same name if the table has one.
     */
    private static String columnName(Schema schema, int fieldId) {
        String name = schema.findColumnName(fieldId);
        if (name == null) {
            throw AgentException.invalidArgument("unknown filter field id: " + fieldId);
        }
        return name;
    }

    private static Expression.Operation operation(FilterExpr.Op op) {
        return switch (op) {
            case EQ -> Expression.Operation.EQ;
            case NEQ -> Expression.Operation.NOT_EQ;
            case GT -> Expression.Operation.GT;
            case GTE -> Expression.Operation.GT_EQ;
            case LT -> Expression.Operation.LT;
            case LTE -> Expression.Operation.LT_EQ;
            case IN -> Expression.Operation.IN;
            case NOT_IN -> Expression.Operation.NOT_IN;
            default -> throw AgentException.invalidArgument("not a predicate operator: " + op);
        };
    }

    private static FilterExpr.Op operation(Expression.Operation op) {
        return switch (op) {
            case EQ -> FilterExpr.Op.EQ;
            case NOT_EQ -> FilterExpr.Op.NEQ;
            case GT -> FilterExpr.Op.GT;
            case GT_EQ -> FilterExpr.Op.GTE;
            case LT -> FilterExpr.Op.LT;
            case LT_EQ -> FilterExpr.Op.LTE;
            case IN -> FilterExpr.Op.IN;
            case NOT_IN -> FilterExpr.Op.NOT_IN;
            case IS_NULL -> FilterExpr.Op.IS_NULL;
            case NOT_NULL -> FilterExpr.Op.NOT_NULL;
            default -> throw AgentException.invalidArgument("unsupported Iceberg predicate: " + op);
        };
    }

    private static TypedValue typed(Object value, Type type) {
        TypedValue.Builder result = TypedValue.newBuilder();
        return switch (type.typeId()) {
            case BOOLEAN -> result.setB((Boolean) value).build();
            case INTEGER -> result.setI64(((Number) value).longValue()).build();
            case LONG -> result.setI64((Long) value).build();
            case FLOAT, DOUBLE -> result.setF64(((Number) value).doubleValue()).build();
            case DATE -> result.setDateDays((Integer) value).build();
            case TIMESTAMP -> ((Types.TimestampType) type).shouldAdjustToUTC()
                    ? result.setTstzMicros((Long) value).build()
                    : result.setTsMicros((Long) value).build();
            case STRING -> result.setS(value.toString()).build();
            case UUID -> result.setUuid16(uuidBytes((UUID) value)).build();
            case FIXED, BINARY -> result.setBinary(bytes((ByteBuffer) value)).build();
            case DECIMAL -> {
                BigDecimal decimal = (BigDecimal) value;
                yield result.setDec(Decimal.newBuilder()
                        .setUnscaledBe(ByteString.copyFrom(decimal.unscaledValue().toByteArray()))
                        .setScale(decimal.scale()).build()).build();
            }
            default -> throw AgentException.invalidArgument("unsupported filter literal type: " + type);
        };
    }

    private static Object value(TypedValue value, Type type) {
        return switch (type.typeId()) {
            case BOOLEAN -> require(value, TypedValue.VCase.B, value.getB());
            case INTEGER -> {
                long wide = (Long) require(value, TypedValue.VCase.I64, value.getI64());
                if (wide < Integer.MIN_VALUE || wide > Integer.MAX_VALUE) {
                    throw AgentException.invalidArgument("literal " + wide
                            + " is out of range for an int column");
                }
                yield (int) wide;
            }
            case LONG -> require(value, TypedValue.VCase.I64, value.getI64());
            case FLOAT -> {
                double wide = (Double) require(value, TypedValue.VCase.F64, value.getF64());
                if (Double.isNaN(wide)) {
                    throw AgentException.invalidArgument("NaN is not a valid filter literal");
                }
                /*
                 * Rounded to a float, the literal is another one: "> 0.1"
                 * would become "> 0.1f", and a file whose float bounds are
                 * all 0.1f would be skipped though 0.1f > 0.1 holds for its
                 * rows as a double comparison.  Only a value a float column
                 * can hold exactly is taken.
                 */
                if ((double) (float) wide != wide) {
                    throw AgentException.invalidArgument("literal " + wide + " is not exactly"
                            + " representable as a float column value; such a predicate must not be"
                            + " pushed down");
                }
                yield (float) wide;
            }
            case DOUBLE -> {
                double d = (Double) require(value, TypedValue.VCase.F64, value.getF64());
                if (Double.isNaN(d)) {
                    throw AgentException.invalidArgument("NaN is not a valid filter literal");
                }
                yield d;
            }
            case DATE -> require(value, TypedValue.VCase.DATE_DAYS, value.getDateDays());
            case TIMESTAMP -> ((Types.TimestampType) type).shouldAdjustToUTC()
                    ? require(value, TypedValue.VCase.TSTZ_MICROS, value.getTstzMicros())
                    : require(value, TypedValue.VCase.TS_MICROS, value.getTsMicros());
            case STRING -> require(value, TypedValue.VCase.S, value.getS());
            case UUID -> uuid((ByteString) require(value, TypedValue.VCase.UUID16, value.getUuid16()));
            case FIXED -> {
                ByteString raw = (ByteString) require(value, TypedValue.VCase.BINARY, value.getBinary());
                int expectedLen = ((Types.FixedType) type).length();
                if (raw.size() != expectedLen) {
                    throw AgentException.invalidArgument("fixed(" + expectedLen
                            + ") literal must contain exactly " + expectedLen + " bytes, got " + raw.size());
                }
                yield ByteBuffer.wrap(raw.toByteArray());
            }
            case BINARY -> ByteBuffer.wrap(
                    ((ByteString) require(value, TypedValue.VCase.BINARY, value.getBinary())).toByteArray());
            case DECIMAL -> {
                Decimal decimal = (Decimal) require(value, TypedValue.VCase.DEC, value.getDec());
                if (decimal.getUnscaledBe().isEmpty()) {
                    throw AgentException.invalidArgument("decimal literal has empty unscaled_be");
                }
                int expectedScale = ((Types.DecimalType) type).scale();
                if (decimal.getScale() != expectedScale) {
                    throw AgentException.invalidArgument("decimal literal scale " + decimal.getScale()
                            + " does not match column scale " + expectedScale);
                }
                yield new BigDecimal(new BigInteger(decimal.getUnscaledBe().toByteArray()),
                        decimal.getScale());
            }
            default -> throw AgentException.invalidArgument("unsupported filter literal type: " + type);
        };
    }

    private static Object require(TypedValue value, TypedValue.VCase expected, Object decoded) {
        if (value.getVCase() != expected) {
            throw AgentException.invalidArgument("expected " + expected + " literal, got " + value.getVCase());
        }
        return decoded;
    }

    private static ByteString uuidBytes(UUID uuid) {
        ByteBuffer bytes = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits());
        return ByteString.copyFrom(bytes.array());
    }

    private static UUID uuid(ByteString bytes) {
        if (bytes.size() != 16) {
            throw AgentException.invalidArgument("uuid16 literal must contain exactly 16 bytes");
        }
        ByteBuffer buffer = bytes.asReadOnlyByteBuffer();
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    private static ByteString bytes(ByteBuffer value) {
        ByteBuffer copy = value.duplicate();
        byte[] data = new byte[copy.remaining()];
        copy.get(data);
        return ByteString.copyFrom(data);
    }

    private static final class ToProtoVisitor extends ExpressionVisitors.ExpressionVisitor<FilterExpr> {
        private final Schema schema;

        private ToProtoVisitor(Schema schema) {
            this.schema = schema;
        }

        @Override
        public FilterExpr not(FilterExpr child) {
            return FilterExpr.newBuilder().setOp(FilterExpr.Op.NOT).addChildren(child).build();
        }

        @Override
        public FilterExpr and(FilterExpr left, FilterExpr right) {
            return junction(FilterExpr.Op.AND, left, right);
        }

        @Override
        public FilterExpr or(FilterExpr left, FilterExpr right) {
            return junction(FilterExpr.Op.OR, left, right);
        }

        /*
         * Iceberg's two-operand And or Or as one node of the contract's: an
         * operand that is the same operator has its operands taken into this
         * node.  So the n operands combine() folded in halves come back as
         * the one node they were sent as, and a residual is never nested
         * deeper than the request's filter.  Each operand is copied once a
         * level it is taken up through: about log2 n times for a node
         * combine() folded, and at most MAX_FILTER_DEPTH times however the
         * request nested its ANDs and ORs.
         */
        private static FilterExpr junction(FilterExpr.Op op, FilterExpr left, FilterExpr right) {
            FilterExpr.Builder node = FilterExpr.newBuilder().setOp(op);
            for (FilterExpr operand : List.of(left, right)) {
                if (operand.getOp() == op) {
                    node.addAllChildren(operand.getChildrenList());
                } else {
                    node.addChildren(operand);
                }
            }
            return node.build();
        }

        @Override
        public <T> FilterExpr predicate(UnboundPredicate<T> predicate) {
            Types.NestedField field = schema.findField(predicate.ref().name());
            if (field == null) {
                throw AgentException.invalidArgument("unknown filter field: " + predicate.ref().name());
            }
            FilterExpr.Builder result = FilterExpr.newBuilder().setOp(operation(predicate.op()))
                    .setFieldId(field.fieldId());
            if (predicate.op() == Expression.Operation.IN
                    || predicate.op() == Expression.Operation.NOT_IN) {
                for (Literal<T> item : predicate.literals()) {
                    result.addLiterals(typed(item.value(), field.type()));
                }
            } else if (predicate.op() != Expression.Operation.IS_NULL
                    && predicate.op() != Expression.Operation.NOT_NULL) {
                result.addLiterals(typed(predicate.literal().value(), field.type()));
            }
            return result.build();
        }

        @Override
        public <T> FilterExpr predicate(BoundPredicate<T> predicate) {
            Types.NestedField field = field(schema, predicate.ref().fieldId());
            FilterExpr.Builder result = FilterExpr.newBuilder().setOp(operation(predicate.op()))
                    .setFieldId(field.fieldId());
            if (predicate.isLiteralPredicate()) {
                result.addLiterals(typed(predicate.asLiteralPredicate().literal().value(),
                        field.type()));
            } else if (predicate.isSetPredicate()) {
                for (T item : predicate.asSetPredicate().literalSet()) {
                    result.addLiterals(typed(item, field.type()));
                }
            }
            return result.build();
        }

        @Override
        public FilterExpr alwaysTrue() {
            throw AgentException.invalidArgument("always-true has no FilterExpr wire representation");
        }

        @Override
        public FilterExpr alwaysFalse() {
            throw AgentException.invalidArgument("always-false has no FilterExpr wire representation");
        }
    }
}
