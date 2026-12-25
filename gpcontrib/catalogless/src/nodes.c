/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "postgres.h"
#include "catalogless.h"
#include "nodes/makefuncs.h"

List *
CataloglessPackDesc(TupleDesc desc)
{
	List	   *data = NIL;
	int			i;

	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		data = lappend(data, list_make4(makeString(pstrdup(NameStr(att->attname))),
										makeInteger(att->atttypid), makeInteger(att->atttypmod), makeInteger(att->attcollation)));
	}
	return data;
}

TupleDesc
CataloglessUnpackDesc(List *data)
{
	TupleDesc	desc = CreateTemplateTupleDesc(list_length(data));
	ListCell   *lc;
	int			i = 1;

	foreach(lc, data)
	{
		List	   *col = lfirst(lc);

		TupleDescInitEntry(desc, i, strVal(linitial(col)), intVal(lsecond(col)), intVal(lthird(col)), 0);
		TupleDescInitEntryCollation(desc, i, intVal(lfourth(col)));
		i++;
	}
	return desc;
}

List *
CataloglessPackPolicy(GpPolicy *policy)
{
	List	   *attrs = NIL,
			   *opclasses = NIL;
	int			i;

	for (i = 0; i < policy->nattrs; i++)
	{
		attrs = lappend_int(attrs, policy->attrs[i]);
		opclasses = lappend_oid(opclasses, policy->opclasses[i]);
	}
	return list_make4(makeInteger(policy->ptype), makeInteger(policy->numsegments), attrs, opclasses);
}

GpPolicy *
CataloglessUnpackPolicy(List *data)
{
	List	   *attrs = lthird(data),
			   *opclasses = lfourth(data);
	GpPolicy   *policy = makeGpPolicy(intVal(linitial(data)), list_length(attrs), intVal(lsecond(data)));
	int			i;

	for (i = 0; i < policy->nattrs; i++)
	{
		policy->attrs[i] = list_nth_int(attrs, i);
		policy->opclasses[i] = list_nth_oid(opclasses, i);
	}
	return policy;
}
