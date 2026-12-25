//---------------------------------------------------------------------------
//	Greenplum Database
//	Copyright (C) 2013 EMC Corp.
//
//	@filename:
//		CLogicalFullOuterJoin.cpp
//
//	@doc:
//		Implementation of full outer join operator
//---------------------------------------------------------------------------

#include "gpopt/operators/CLogicalFullOuterJoin.h"

#include "gpos/base.h"

#include "gpopt/base/CColRefSet.h"
#include "gpopt/base/CKeyCollection.h"
#include "gpopt/operators/CExpression.h"
#include "gpopt/operators/CExpressionHandle.h"

using namespace gpopt;


//---------------------------------------------------------------------------
//	@function:
//		CLogicalFullOuterJoin::CLogicalFullOuterJoin
//
//	@doc:
//		ctor
//
//---------------------------------------------------------------------------
CLogicalFullOuterJoin::CLogicalFullOuterJoin(CMemoryPool *mp,
											 CXform::EXformId origin_xform)
	: CLogicalJoin(mp, origin_xform)
{
	GPOS_ASSERT(nullptr != mp);
}


//---------------------------------------------------------------------------
//	@function:
//		CLogicalFullOuterJoin::DeriveMaxCard
//
//	@doc:
//		Derive max card
//
//---------------------------------------------------------------------------
CMaxCard
CLogicalFullOuterJoin::DeriveMaxCard(CMemoryPool *,	 // mp
									 CExpressionHandle &exprhdl) const
{
	CMaxCard left_child_maxcard = exprhdl.DeriveMaxCard(0);
	CMaxCard right_child_maxcard = exprhdl.DeriveMaxCard(1);

	// either all pairs of rows match, or none does
	CMaxCard all_match = left_child_maxcard;
	all_match *= right_child_maxcard;
	CMaxCard none_match = left_child_maxcard;
	none_match += right_child_maxcard;

	return all_match <= none_match ? none_match : all_match;
}

//---------------------------------------------------------------------------
//	@function:
//		CLogicalFullOuterJoin::DeriveKeyCollection
//
//	@doc:
//		The combined keys of the children are a key, unless each child can have
//		an unmatched row with a NULL key: both of these rows have only NULLs in
//		the combined key.
//
//---------------------------------------------------------------------------
CKeyCollection *
CLogicalFullOuterJoin::DeriveKeyCollection(CMemoryPool *mp,
										   CExpressionHandle &exprhdl) const
{
	CKeyCollection *pkc = PkcCombineKeys(mp, exprhdl);
	if (nullptr == pkc)
	{
		return nullptr;
	}

	CColRefArray *colref_array = pkc->PdrgpcrKey(mp);
	CColRefSet *pcrsKey = GPOS_NEW(mp) CColRefSet(mp, colref_array);
	colref_array->Release();
	BOOL is_key = !pcrsKey->IsDisjoint(exprhdl.DeriveNotNullColumns(0)) ||
				  !pcrsKey->IsDisjoint(exprhdl.DeriveNotNullColumns(1));
	pcrsKey->Release();
	if (!is_key)
	{
		pkc->Release();
		return nullptr;
	}

	return pkc;
}

//---------------------------------------------------------------------------
//	@function:
//		CLogicalFullOuterJoin::PxfsCandidates
//
//	@doc:
//		Get candidate xforms
//
//---------------------------------------------------------------------------
CXformSet *
CLogicalFullOuterJoin::PxfsCandidates(CMemoryPool *mp) const
{
	CXformSet *xform_set = GPOS_NEW(mp) CXformSet(mp);
	(void) xform_set->ExchangeSet(CXform::ExfExpandFullOuterJoin);
	(void) xform_set->ExchangeSet(CXform::ExfImplementFullOuterMergeJoin);
	(void) xform_set->ExchangeSet(CXform::ExfFullJoinCommutativity);
	(void) xform_set->ExchangeSet(CXform::ExfFullOuterJoin2HashJoin);
	return xform_set;
}

// EOF
