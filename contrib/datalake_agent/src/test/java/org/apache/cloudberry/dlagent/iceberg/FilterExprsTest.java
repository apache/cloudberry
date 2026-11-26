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
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.TypedValue;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The contract's FilterExpr to and from Iceberg expressions. */
class FilterExprsTest {
    /*
     * A top-level id, and an id of the same short name inside a struct.  Both
     * are optional, so that binding keeps a null check as a predicate.
     */
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "payload", Types.StructType.of(
                    Types.NestedField.optional(3, "id", Types.LongType.get()))));

    private final FilterExprs filters = new FilterExprs();

    private static FilterExpr predicate(FilterExpr.Op op, int fieldId, long... literals) {
        FilterExpr.Builder result = FilterExpr.newBuilder().setOp(op).setFieldId(fieldId);
        for (long literal : literals) {
            result.addLiterals(TypedValue.newBuilder().setI64(literal));
        }
        return result.build();
    }

    /*
     * Every kind of predicate names the field the request's id names: bound
     * to the top-level id instead, a filter on payload.id would prune files
     * by the other column's bounds.
     */
    @Test
    void aPredicateOnANestedFieldBindsToThatField() {
        List<Executable> checks = new ArrayList<>();
        for (int fieldId : new int[] {1, 3}) {
            for (FilterExpr proto : List.of(
                    predicate(FilterExpr.Op.EQ, fieldId, 7),
                    predicate(FilterExpr.Op.LT, fieldId, 7),
                    predicate(FilterExpr.Op.IN, fieldId, 7, 8),
                    predicate(FilterExpr.Op.NOT_IN, fieldId, 7, 8),
                    predicate(FilterExpr.Op.IS_NULL, fieldId),
                    predicate(FilterExpr.Op.NOT_NULL, fieldId))) {
                checks.add(() -> {
                    Expression expression = filters.fromProto(proto, SCHEMA);
                    Expression bound = Binder.bind(SCHEMA.asStruct(), expression, true);
                    assertEquals(fieldId, assertInstanceOf(BoundPredicate.class, bound).ref().fieldId(),
                            proto.getOp() + " on field " + fieldId + " became " + expression);
                    assertEquals(fieldId, filters.toProto(expression, SCHEMA).getFieldId(),
                            proto.getOp() + " on field " + fieldId + " came back as another field");
                });
            }
        }
        assertAll(checks);
    }

    /* How many levels an Iceberg expression is nested, a predicate being one. */
    private static int levels(Expression expression) {
        if (expression instanceof And and) {
            return 1 + Math.max(levels(and.left()), levels(and.right()));
        }
        if (expression instanceof Or or) {
            return 1 + Math.max(levels(or.left()), levels(or.right()));
        }
        if (expression instanceof Not not) {
            return 1 + levels(not.child());
        }
        return 1;
    }

    private static FilterExpr junction(FilterExpr.Op op, FilterExpr... operands) {
        return FilterExpr.newBuilder().setOp(op).addAllChildren(List.of(operands)).build();
    }

    /*
     * An AND or an OR of n operands is folded into Iceberg's two-operand
     * nodes in halves, ceil(log2 n) levels of them, and comes back as the
     * one node it was sent as, its operands in their order.  An operand of
     * the same operator is taken into its parent on the way back, so what
     * comes back is never nested deeper than what was sent.
     */
    @Test
    void aWideAndOrOrIsFoldedInHalvesAndComesBackWhole() {
        for (int n : new int[] {2, 3, 110, 500, 9_999}) {
            for (FilterExpr.Op op : List.of(FilterExpr.Op.AND, FilterExpr.Op.OR)) {
                FilterExpr.Builder sent = FilterExpr.newBuilder().setOp(op);
                for (int i = 0; i < n; i++) {
                    sent.addChildren(predicate(FilterExpr.Op.EQ, 1, i));
                }
                Expression expression = filters.fromProto(sent.build(), SCHEMA);
                int halvings = 32 - Integer.numberOfLeadingZeros(n - 1);
                assertEquals(halvings + 1, levels(expression), op + " of " + n);
                assertEquals(sent.build(), filters.toProto(expression, SCHEMA), op + " of " + n);
            }
        }

        FilterExpr nested = junction(FilterExpr.Op.AND, predicate(FilterExpr.Op.EQ, 1, 1),
                junction(FilterExpr.Op.AND, predicate(FilterExpr.Op.EQ, 1, 2),
                        junction(FilterExpr.Op.OR, predicate(FilterExpr.Op.EQ, 1, 3),
                                predicate(FilterExpr.Op.EQ, 1, 4))));
        assertEquals(junction(FilterExpr.Op.AND, predicate(FilterExpr.Op.EQ, 1, 1),
                        predicate(FilterExpr.Op.EQ, 1, 2),
                        junction(FilterExpr.Op.OR, predicate(FilterExpr.Op.EQ, 1, 3),
                                predicate(FilterExpr.Op.EQ, 1, 4))),
                filters.toProto(filters.fromProto(nested, SCHEMA), SCHEMA));
    }

    /*
     * A filter is at most MAX_FILTER_DEPTH levels deep and MAX_FILTER_NODES
     * nodes large; the literals of an IN are not nodes.  Past either it is
     * refused, however far past: a message built in this process has no
     * parser's limit on its depth, and the check does not follow it down.
     */
    @Test
    void aFilterPastTheLimitsIsRefused() {
        filters.fromProto(IcebergTablesTest.alternating(FilterExprs.MAX_FILTER_DEPTH), SCHEMA);
        filters.fromProto(IcebergTablesTest.flatOr(FilterExprs.MAX_FILTER_NODES - 1), SCHEMA);
        long[] values = new long[3 * FilterExprs.MAX_FILTER_NODES];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        filters.fromProto(predicate(FilterExpr.Op.IN, 1, values), SCHEMA);

        AgentException deep = assertThrows(AgentException.class, () -> filters.fromProto(
                IcebergTablesTest.alternating(FilterExprs.MAX_FILTER_DEPTH + 1), SCHEMA));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, deep.code());
        assertTrue(deep.getMessage().contains("more than 64 levels"), deep.getMessage());
        AgentException large = assertThrows(AgentException.class, () -> filters.fromProto(
                IcebergTablesTest.flatOr(FilterExprs.MAX_FILTER_NODES), SCHEMA));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, large.code());
        assertTrue(large.getMessage().contains("more than 10000 expressions"), large.getMessage());

        FilterExpr built = predicate(FilterExpr.Op.EQ, 1, 7);
        for (int i = 0; i < 100_000; i++) {
            built = FilterExpr.newBuilder().setOp(FilterExpr.Op.NOT).addChildren(built).build();
        }
        FilterExpr deepest = built;
        AgentException refused = assertThrows(AgentException.class, () -> filters.fromProto(deepest, SCHEMA));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, refused.code());
    }

    private static final Schema TYPED = new Schema(
            Types.NestedField.optional(1, "f", Types.FloatType.get()),
            Types.NestedField.optional(2, "i", Types.IntegerType.get()),
            Types.NestedField.optional(3, "d", Types.DecimalType.of(5, 2)),
            Types.NestedField.optional(4, "ts", Types.TimestampType.withoutZone()));

    private static FilterExpr compare(FilterExpr.Op op, int fieldId, TypedValue... literals) {
        FilterExpr.Builder result = FilterExpr.newBuilder().setOp(op).setFieldId(fieldId);
        for (TypedValue literal : literals) {
            result.addLiterals(literal);
        }
        return result.build();
    }

    private static TypedValue f64(double value) {
        return TypedValue.newBuilder().setF64(value).build();
    }

    private static Object boundLiteral(Expression expression) {
        Expression bound = Binder.bind(TYPED.asStruct(), expression, true);
        return assertInstanceOf(BoundPredicate.class, bound).asLiteralPredicate().literal().value();
    }

    /*
     * A literal is taken only as the value it is.  A double that a float
     * column holds only rounded -- 0.1, say -- would turn "f > 0.1" into
     * "f > 0.1f", and prune a file whose rows are all 0.1f, which are greater
     * than 0.1 as SQL compares them: refused.  So is an int out of range.  A
     * decimal of another scale, or a timestamp of the other kind, is not
     * converted either.  What a column holds exactly passes as it is.
     */
    @Test
    void aLiteralTheColumnHoldsOnlyAsAnotherValueIsRefused() {
        for (FilterExpr changed : List.of(
                compare(FilterExpr.Op.GT, 1, f64(0.1)),
                compare(FilterExpr.Op.EQ, 1, f64(1e300)),
                compare(FilterExpr.Op.IN, 1, f64(0.5), f64(16777217.0)),
                compare(FilterExpr.Op.LT, 2, TypedValue.newBuilder().setI64(1L << 31).build()),
                compare(FilterExpr.Op.EQ, 3, TypedValue.newBuilder().setDec(
                        org.apache.cloudberry.dlagent.proto.Decimal.newBuilder()
                                .setUnscaledBe(com.google.protobuf.ByteString.copyFrom(new byte[] {1}))
                                .setScale(1)).build()),
                compare(FilterExpr.Op.EQ, 4, TypedValue.newBuilder().setTstzMicros(1).build()))) {
            AgentException refused = assertThrows(AgentException.class, () -> filters.fromProto(changed, TYPED),
                    changed.toString());
            assertEquals(AgentException.Code.INVALID_ARGUMENT, refused.code(), changed.toString());
        }
        assertTrue(assertThrows(AgentException.class, () -> filters.fromProto(
                compare(FilterExpr.Op.GT, 1, f64(0.1)), TYPED)).getMessage()
                .contains("not exactly representable as a float column value"));

        assertEquals(0.5f, boundLiteral(filters.fromProto(compare(FilterExpr.Op.GT, 1, f64(0.5)), TYPED)));
        assertEquals((float) 0.1f, boundLiteral(filters.fromProto(
                compare(FilterExpr.Op.GT, 1, f64((double) 0.1f)), TYPED)));
        assertEquals(Float.POSITIVE_INFINITY, boundLiteral(filters.fromProto(
                compare(FilterExpr.Op.LT, 1, f64(Double.POSITIVE_INFINITY)), TYPED)));
        assertEquals(new java.math.BigDecimal("123456.78"), boundLiteral(filters.fromProto(
                compare(FilterExpr.Op.LT, 3, TypedValue.newBuilder().setDec(
                        org.apache.cloudberry.dlagent.proto.Decimal.newBuilder()
                                .setUnscaledBe(com.google.protobuf.ByteString.copyFrom(
                                        java.math.BigInteger.valueOf(12345678).toByteArray()))
                                .setScale(2)).build()), TYPED)),
                "a decimal wider than the column is compared as it is, never rounded");
    }
}
