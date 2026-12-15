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

import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.TypedValue;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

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
}
