//---------------------------------------------------------------------------
//	Greenplum Database
//	Copyright (C) 2024 VMware by Broadcom
//
//	@filename:
//		CPhysicalFullHashJoin.cpp
//
//	@doc:
//		Implementation of full hash join operator
//---------------------------------------------------------------------------

#include "gpopt/operators/CPhysicalFullHashJoin.h"

#include "gpos/base.h"

#include "gpopt/base/CDistributionSpecHashed.h"
#include "gpopt/base/CDistributionSpecRandom.h"
#include "gpopt/base/CUtils.h"
#include "gpopt/operators/CExpressionHandle.h"
#include "gpopt/operators/CPhysical.h"
#include "gpopt/operators/CPhysicalHashJoin.h"


using namespace gpopt;


//---------------------------------------------------------------------------
//	@function:
//		CPhysicalFullHashJoin::CPhysicalFullHashJoin
//
//	@doc:
//		Ctor
//
//---------------------------------------------------------------------------
CPhysicalFullHashJoin::CPhysicalFullHashJoin(
	CMemoryPool *mp, CExpressionArray *pdrgpexprOuterKeys,
	CExpressionArray *pdrgpexprInnerKeys, IMdIdArray *hash_opfamilies,
	BOOL is_null_aware, CXform::EXformId origin_xform)
	: CPhysicalHashJoin(mp, pdrgpexprOuterKeys, pdrgpexprInnerKeys,
						hash_opfamilies, is_null_aware, origin_xform)
{
	ULONG ulDistrReqs = 1 + NumDistrReq();
	SetDistrRequests(ulDistrReqs);
	SetPartPropagateRequests(2);
}

//---------------------------------------------------------------------------
//	@function:
//		CPhysicalFullHashJoin::Ped
//
//	@doc:
//		Compute required distribution of the n-th child
//
//---------------------------------------------------------------------------
CEnfdDistribution *
CPhysicalFullHashJoin::Ped(CMemoryPool *mp, CExpressionHandle &exprhdl,
						   CReqdPropPlan *prppInput, ULONG child_index,
						   CDrvdPropArray *pdrgpdpCtxt, ULONG ulOptReq)
{
	return PedRightOrFullJoin(mp, exprhdl, prppInput, child_index, pdrgpdpCtxt,
							  ulOptReq);
}

//---------------------------------------------------------------------------
//	@function:
//		CPhysicalFullHashJoin::PdsDerive
//
//	@doc:
//		Derive distribution
//
//---------------------------------------------------------------------------
CDistributionSpec *
CPhysicalFullHashJoin::PdsDerive(CMemoryPool *mp,
								 CExpressionHandle &exprhdl) const
{
	GPOS_ASSERT(EopPhysicalFullHashJoin == Eopid());

	// Both left and right side are nullable
	CDistributionSpec *pdsLeft = exprhdl.Pdpplan(0 /*child_index*/)->Pds();
	CDistributionSpec *pdsRight = exprhdl.Pdpplan(1 /*child_index*/)->Pds();

	if (CDistributionSpec::EdtHashed == pdsRight->Edt())
	{
		GPOS_ASSERT(CDistributionSpec::EdtHashed == pdsLeft->Edt());
		CDistributionSpecHashed *pdshashedLeft =
			CDistributionSpecHashed::PdsConvert(pdsLeft);
		CDistributionSpecHashed *pdshashedRight =
			CDistributionSpecHashed::PdsConvert(pdsRight);

		// both sides are nullable
		CDistributionSpecHashed *pdshashedLeftCopy =
			pdshashedLeft->PdshashedNullExtended(mp);
		CDistributionSpecHashed *pdshashedRightCopy =
			pdshashedRight->PdshashedNullExtended(mp);

		if (nullptr == pdshashedLeftCopy && nullptr == pdshashedRightCopy)
		{
			return GPOS_NEW(mp) CDistributionSpecRandom();
		}
		if (nullptr == pdshashedLeftCopy)
		{
			return pdshashedRightCopy;
		}
		if (nullptr == pdshashedRightCopy)
		{
			return pdshashedLeftCopy;
		}

		if (pdshashedLeft->IsCoveredBy(PdrgpexprOuterKeys()) &&
			pdshashedRight->IsCoveredBy(PdrgpexprInnerKeys()))
		{
			// If both sides are hashed on subsets of hash join keys, join's output is
			// distributed on the right spec or (equivalently) on the left spec. So we
			// create a new spec and mark outer and inner as equivalent.
			CDistributionSpecHashed *combined_hashed_spec =
				pdshashedLeftCopy->Combine(mp, pdshashedRightCopy);
			pdshashedLeftCopy->Release();
			pdshashedRightCopy->Release();
			return combined_hashed_spec;
		}

		pdshashedRightCopy->Release();
		return pdshashedLeftCopy;
	}

	// We don't expect the right child to deliver tainted replicated
	// Tainted replicated doesn't satisfy the distribution request that
	// full hash join sends to its right child -- HASH or coordinator-only
	// SINGLETON. A tainted replicated input would then be enforced
	// into HASH or SINGLETON.
	GPOS_ASSERT(CDistributionSpec::EdtTaintedReplicated != pdsRight->Edt());

	// If the left spec is replicated or universal, return the right spec.
	// Otherwise, return the left spec.
	//
	// In hash join, we always optimize the right child before the left.
	// The request sent to the right child has to be satisfied, whereas
	// the request sent to the left child has to be matched (more strict).
	//
	// So when the left side delivers replicated, the request sent to the
	// left side has to be replicated. And this happens when the right side
	// delivers replicated. In this case, deriving the full hash join
	// property from left or right side would be equivalent.
	//
	// When the left side delivers universal, the request sent to the left
	// side can be replicated or singleton, because universal matches
	// replicated and singleton. If the request sent to the left side is
	// replicated, the right side also delivers replicated. If the request
	// sent to the left side is singleton, the right side may deliver
	// singleton or universal. To summarize, we have three combinations of
	// derived spec pairs from the join children --
	// <universal, replicated>
	// <universal, singleton>
	// <universal, universal>
	// And in all three scenarios, it's safe to derive the full join
	// property from the right spec.
	if (CDistributionSpec::EdtStrictReplicated == pdsLeft->Edt() ||
		CDistributionSpec::EdtUniversal == pdsLeft->Edt())
	{
		pdsRight->AddRef();
		return pdsRight;
	}
	else
	{
		pdsLeft->AddRef();
		return pdsLeft;
	}
}

// EOF
