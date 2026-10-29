/*--------------------------------------------------------------------------
 *
 * test_mcxt_mem_tracker.c
 *		Test correctness of memory context accounting.
 *
 * Copyright (c) 2022-2023, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		src/test/modules/test_mcxt_mem_tracker/test_mcxt_mem_tracker.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "fmgr.h"
#include "utils/memutils.h"

#undef Assert
#define Assert(cond) \
do { \
	if (!(cond)) \
		elog(ERROR, "test_mcxt_mem_tracker: %s failed", #cond); \
} while (0)

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(check_rebind);
PG_FUNCTION_INFO_V1(check_peak_usage_propagation);
PG_FUNCTION_INFO_V1(check_alloc_and_free_for_context_types);
PG_FUNCTION_INFO_V1(check_mcxt_set_peak_space);
PG_FUNCTION_INFO_V1(check_no_double_substraction);
PG_FUNCTION_INFO_V1(check_accuracy_peak_usage_aggregation);

#define ASetNew(parent, name) \
	AllocSetContextCreate(parent, name, \
		ALLOCSET_DEFAULT_MINSIZE, \
		ALLOCSET_DEFAULT_INITSIZE, \
		ALLOCSET_DEFAULT_INITSIZE)

/* test helpers */

/* this function should be called only after context creation */
static void
start_peak_usage_and_validate(MemoryContext cxt, Size expected_size)
{
	MemoryContextDeclareAccountingRoot(cxt);
	/* Slab ctor does't change mem_allocated */
	if (!IsA(cxt, SlabContext))
		Assert(cxt->mem_allocated > 0);
	Assert(cxt->memTracker != NULL);
	Assert(cxt->memTracker->owner == cxt);
	Assert(cxt->memTracker->currentUsage == expected_size);
	Assert(cxt->memTracker->peakUsage == cxt->memTracker->currentUsage);
}

static void
check_alloc_and_free(MemoryContext cxt)
{
	MemCxtSubtreeAllocTracker *cxtTracker;
	Size		startMem = 0;
	Size		prevCurrent = 0;
	Size		peakVal = 0;
	void	   *ptrSmall,
			   *ptrBig1,
			   *ptrBig2;

	start_peak_usage_and_validate(cxt, cxt->mem_allocated);

	/* setup */
	cxtTracker = cxt->memTracker;
	startMem = cxt->mem_allocated;
	prevCurrent = cxt->memTracker->currentUsage;

	/* small size allocation won't trigger new block allocation */
	ptrSmall = MemoryContextAlloc(cxt, 24);
	Assert(prevCurrent == cxtTracker->currentUsage);
	Assert(cxtTracker->currentUsage == cxtTracker->peakUsage);
	prevCurrent = cxtTracker->currentUsage;

	/* check allocation for "big" block */
	ptrBig1 = MemoryContextAlloc(cxt, ALLOCSET_DEFAULT_INITSIZE);
	Assert(prevCurrent < cxtTracker->currentUsage);
	Assert(cxtTracker->currentUsage == cxtTracker->peakUsage);
	prevCurrent = cxtTracker->currentUsage;

	/*
	 * check allocation for "bigger" block so further pfree ASet would remove
	 * it
	 */
	ptrBig2 = MemoryContextAlloc(cxt, ALLOCSET_DEFAULT_INITSIZE * 2);
	Assert(prevCurrent < cxtTracker->currentUsage);
	Assert(cxtTracker->currentUsage == cxtTracker->peakUsage);
	prevCurrent = cxtTracker->currentUsage;
	peakVal = cxtTracker->currentUsage;

	/* check pfree  */
	pfree(ptrBig2);
	Assert(prevCurrent >= cxtTracker->currentUsage);
	if (cxt->type == T_AllocSetContext) /* decrease */
		Assert(prevCurrent > cxtTracker->currentUsage);

	prevCurrent = cxtTracker->currentUsage;

	/* check reset */
	MemoryContextReset(cxt);
	Assert(cxt->memTracker == cxtTracker);	/* check group doesn't change
											 * after reset */
	Assert(prevCurrent > cxtTracker->currentUsage);
	Assert(startMem == cxtTracker->currentUsage);
	Assert(peakVal == cxtTracker->peakUsage);

	(void) ptrSmall;
	(void) ptrBig1;
}

static void
check_no_assert_mcxt_delete(MemoryContext cxt, Size size)
{
	int			times = 5;

	for (int i = 0; i < times; i++)
		MemoryContextAlloc(cxt, size);

	MemoryContextDelete(cxt);
}

/* tests */
Datum
check_peak_usage_propagation(PG_FUNCTION_ARGS)
{
	MemoryContext top,
				mid,
				leaf;
	MemCxtSubtreeAllocTracker *topTracker;
	Size		prevPeak = 0;

	/* create top level tracker group ctx */
	top = ASetNew(NULL, "top");
	start_peak_usage_and_validate(top, top->mem_allocated);

	topTracker = top->memTracker;
	prevPeak = top->memTracker->currentUsage;

	/*
	 * crete child context with new tracker group and check that mem usage
	 * propagated
	 */
	mid = ASetNew(top, "mid");
	start_peak_usage_and_validate(mid, mid->mem_allocated);
	Assert(prevPeak + mid->mem_allocated == topTracker->currentUsage);
	Assert(topTracker->currentUsage == topTracker->peakUsage);
	prevPeak = topTracker->currentUsage;

	/*
	 * crete leaf cxt with new tracker group and check that mem usage
	 * propagated
	 */
	leaf = GenerationContextCreate(mid, "leaf", ALLOCSET_DEFAULT_SIZES);
	start_peak_usage_and_validate(leaf, leaf->mem_allocated);
	Assert(prevPeak + leaf->mem_allocated == topTracker->currentUsage);
	Assert(topTracker->currentUsage == topTracker->peakUsage);
	prevPeak = topTracker->currentUsage;

	/* check that allocation on leaf cxt allocation propagated */
	MemoryContextAlloc(leaf, 12000);
	Assert(prevPeak < topTracker->currentUsage);
	Assert(topTracker->currentUsage == topTracker->peakUsage);
	prevPeak = topTracker->currentUsage;

	/*
	 * reset the middle ctx (leaf would be deleted), and check the decrement
	 * propagated
	 */
	MemoryContextReset(mid);
	Assert(mid->memTracker->owner == mid);	/* dummy check */
	Assert(topTracker->peakUsage == prevPeak);
	Assert(topTracker->currentUsage == top->mem_allocated + mid->mem_allocated);
	Assert(topTracker->currentUsage < topTracker->peakUsage);
	Assert(mid->memTracker->peakUsage < topTracker->peakUsage);

	MemoryContextDelete(top);
	PG_RETURN_BOOL(true);
}

Datum
check_alloc_and_free_for_context_types(PG_FUNCTION_ARGS)
{
	MemoryContext aset = ASetNew(NULL, "aset");
	MemoryContext gen = GenerationContextCreate(NULL, "generation", ALLOCSET_DEFAULT_SIZES);

	check_alloc_and_free(aset);
	check_alloc_and_free(gen);

	/*
	 * check_alloc_and_free cannot be used for a Slab context because Slab
	 * only allocates fixed-size chunks.
	 */
	{
#define NUM_BLOCKS 6
		void	   *arr[NUM_BLOCKS];
		int			prev;
		const Size	chnkSz = 3500;	/* two chunks per slab block */
		MemoryContext slab = SlabContextCreate(NULL, "slab", SLAB_DEFAULT_BLOCK_SIZE, chnkSz);

		start_peak_usage_and_validate(slab, 0);

		MemoryContextAlloc(slab, chnkSz);
		Assert(slab->mem_allocated > 0);
		Assert(slab->mem_allocated == slab->memTracker->currentUsage);
		Assert(slab->mem_allocated == slab->memTracker->peakUsage);

		prev = slab->mem_allocated;

		/* check nothnig change at second allocation - no block allocated */
		MemoryContextAlloc(slab, chnkSz);
		Assert(slab->mem_allocated == prev);

		/* Perform multiple allocations to create new blocks internally */
		for (int i = 0; i < NUM_BLOCKS; i++)
			arr[i] = MemoryContextAlloc(slab, chnkSz);
		Assert(slab->mem_allocated > prev);
		Assert(slab->mem_allocated == slab->memTracker->currentUsage);
		Assert(slab->mem_allocated == slab->memTracker->peakUsage);
		prev = slab->memTracker->peakUsage;

		/*
		 * SlabFree only releases memory back to the OS in specific cases.
		 * This test intentionally does not trigger it to avoid flakines
		 */
		for (int i = 0; i < NUM_BLOCKS; i++)
			pfree(arr[i]);

		Assert(slab->mem_allocated == prev);
		Assert(slab->memTracker->currentUsage == prev);
		Assert(slab->memTracker->peakUsage == prev);

		MemoryContextReset(slab);
		Assert(slab->mem_allocated == 0);
		Assert(slab->mem_allocated == slab->memTracker->currentUsage);
		Assert(slab->mem_allocated < slab->memTracker->peakUsage);

		MemoryContextDelete(slab);
#undef NUM_BLOCKS
	}

	MemoryContextDelete(aset);
	MemoryContextDelete(gen);
	PG_RETURN_BOOL(true);
}

Datum
check_rebind(PG_FUNCTION_ARGS)
{
	/* all context rebind performed inside MemoryContextSetParent */

	/*
	 * start tracking on context tree only calculation and setting up
	 * memTracker relationship
	 */
	{
		MemoryContext root = ASetNew(NULL, "root");
		MemoryContext mid = ASetNew(root, "mid");
		MemoryContext leaf = ASetNew(mid, "leaf");

		Assert(root->memTracker == NULL);
		Assert(mid->memTracker == NULL);
		Assert(leaf->memTracker == NULL);

		start_peak_usage_and_validate(mid, mid->mem_allocated + leaf->mem_allocated);
		Assert(mid->memTracker == leaf->memTracker);

		start_peak_usage_and_validate(root, mid->memTracker->currentUsage + root->mem_allocated);
		Assert(root->memTracker == mid->memTracker->parent);

		MemoryContextDelete(root);
	}

	/*
	 * rebind non tracker root context tree to other context without group -
	 * unpins context tree from old group and triggers usage calcultion
	 */
	{
		MemoryContext newRoot = ASetNew(NULL, "new root");
		MemoryContext root = ASetNew(NULL, "root");
		MemoryContext mid,
					leaf;

		start_peak_usage_and_validate(root, root->mem_allocated);

		mid = ASetNew(root, "mid");
		leaf = ASetNew(mid, "leaf");
		Assert(root->memTracker == mid->memTracker);
		Assert(root->memTracker == leaf->memTracker);
		Assert(root->memTracker->currentUsage ==
			   root->mem_allocated + leaf->mem_allocated + mid->mem_allocated);

		MemoryContextSetParent(mid, newRoot);
		Assert(mid->memTracker == NULL);
		Assert(leaf->memTracker == NULL);
		Assert(root->memTracker->currentUsage == root->mem_allocated);

		MemoryContextDelete(root);
		MemoryContextDelete(newRoot);
	}

	/* rebind to the same tracker - nothing changes */
	{
		MemoryContext root = ASetNew(NULL, "root");
		MemoryContext leaf1,
					leaf2;
		MemCxtSubtreeAllocTracker *tr;
		MemCxtSubtreeAllocTracker trData;

		/* setup */
		start_peak_usage_and_validate(root, root->mem_allocated);
		tr = root->memTracker;
		leaf1 = ASetNew(root, "leaf1");
		leaf2 = ASetNew(root, "leaf2");
		trData = *tr;			/* store theby value */

		/* check that after rebinding nothing changes */
		MemoryContextSetParent(leaf1, leaf2);
		MemoryContextSetParent(leaf1, root);
		Assert(root->memTracker == tr);
		Assert(leaf1->memTracker == tr);
		Assert(leaf2->memTracker == tr);
		Assert(memcmp(&trData, tr, sizeof(trData)) == 0);

		MemoryContextDelete(root);
	}

	/*
	 * rebind non tracker root context with tracker root (and not) descendants
	 * to new tracker must perform mem usage recalculation and rebind
	 * descendants
	 */
	{
		MemoryContext oldRoot = ASetNew(NULL, "oldRoot");
		MemoryContext newRoot = ASetNew(NULL, "newRoot");
		MemoryContext toRebind,
					cxt1,
					cxt2,
					leaf1,
					leaf2;
		MemCxtSubtreeAllocTracker *cxt2Tracker;
		Size		reparentSize = 0;

		/* setup */
		start_peak_usage_and_validate(newRoot, newRoot->mem_allocated);
		start_peak_usage_and_validate(oldRoot, oldRoot->mem_allocated);

		/* init non tracker root descendants */
		toRebind = ASetNew(oldRoot, "toRebind");
		cxt1 = ASetNew(toRebind, "cxt1");
		leaf1 = ASetNew(cxt1, "leaf1");

		/* init tracker root descendant and it's childs */
		cxt2 = ASetNew(toRebind, "cxt2");
		start_peak_usage_and_validate(cxt2, cxt2->mem_allocated);
		cxt2Tracker = cxt2->memTracker;
		leaf2 = ASetNew(cxt2, "leaf2");

		reparentSize = toRebind->mem_allocated + cxt1->mem_allocated +
			leaf1->mem_allocated + cxt2->memTracker->currentUsage;
		Assert(toRebind->memTracker == oldRoot->memTracker);
		Assert(toRebind->memTracker == cxt1->memTracker);
		Assert(toRebind->memTracker == cxt2->memTracker->parent);
		Assert(leaf1->memTracker == toRebind->memTracker);
		Assert(leaf2->memTracker == cxt2Tracker);
		Assert(oldRoot->memTracker->currentUsage == oldRoot->mem_allocated + reparentSize);

		MemoryContextSetParent(toRebind, newRoot);
		/* check that tracker is changed for non group owner descendants */
		Assert(toRebind->memTracker == newRoot->memTracker);
		Assert(cxt1->memTracker == newRoot->memTracker);
		Assert(leaf1->memTracker == newRoot->memTracker);

		/*
		 * check that parent tracker is only changed for tracker root
		 * descendants
		 */
		Assert(cxt2->memTracker == cxt2Tracker);
		Assert(leaf2->memTracker == cxt2Tracker);
		Assert(cxt2->memTracker->parent == newRoot->memTracker);

		/* check recalculation */
		Assert(newRoot->memTracker->currentUsage == newRoot->mem_allocated + reparentSize);
		Assert(oldRoot->memTracker->currentUsage == oldRoot->mem_allocated);

		MemoryContextDelete(oldRoot);
		MemoryContextDelete(newRoot);
	}

	/*
	 * rebind tracker root context to other parent won't recreate tracker -
	 * only relink context childs and recalculates
	 */
	{
		MemoryContext toRebind = ASetNew(NULL, "toRebind");
		MemoryContext newRoot = ASetNew(NULL, "newRoot");
		MemoryContext cxt1,
					cxt2,
					leaf;
		MemCxtSubtreeAllocTracker *oldTracker,
				   *cxt2Tracker;
		MemCxtSubtreeAllocTracker oldTrackerData;

		/* setup */
		start_peak_usage_and_validate(toRebind, toRebind->mem_allocated);
		start_peak_usage_and_validate(newRoot, newRoot->mem_allocated);

		cxt1 = ASetNew(toRebind, "cxt1");
		cxt2 = ASetNew(toRebind, "cxt2");
		start_peak_usage_and_validate(cxt2, cxt2->mem_allocated);
		cxt2Tracker = cxt2->memTracker;
		leaf = ASetNew(cxt2, "leaf");

		Assert(toRebind->memTracker == cxt1->memTracker);
		Assert(toRebind->memTracker == cxt2->memTracker->parent);
		Assert(leaf->memTracker == cxt2Tracker);

		oldTracker = toRebind->memTracker;
		oldTrackerData = *oldTracker;

		MemoryContextSetParent(toRebind, newRoot);

		/* check tracker root wasn't changed */
		Assert(oldTracker == toRebind->memTracker);
		Assert(toRebind->memTracker->owner == toRebind);
		/* check that mem tracker changed only parent */
		oldTrackerData.parent = newRoot->memTracker;
		Assert(memcmp(&oldTrackerData, toRebind->memTracker, sizeof(oldTrackerData)) == 0);

		/* check descendants wasn't relinked  */
		Assert(cxt1->memTracker == oldTracker);
		Assert(cxt2->memTracker->parent == oldTracker);
		/* check that nested group doesn't change links */
		Assert(cxt2->memTracker == cxt2Tracker);
		Assert(leaf->memTracker == cxt2Tracker);

		MemoryContextDelete(newRoot);
	}

	/*
	 * rebind context tree (non tracker root) to existing tracker triggers
	 * only usage calculation
	 */
	{
		MemoryContext newRoot = ASetNew(NULL, "new root");
		MemoryContext oldRoot = ASetNew(NULL, "old root");
		MemCxtSubtreeAllocTracker *oldTracker,
				   *newTracker;
		MemoryContext mid,
					leaf;
		Size		diff;

		start_peak_usage_and_validate(newRoot, newRoot->mem_allocated);
		start_peak_usage_and_validate(oldRoot, oldRoot->mem_allocated);
		oldTracker = oldRoot->memTracker;
		newTracker = newRoot->memTracker;
		mid = ASetNew(oldRoot, "mid");
		leaf = ASetNew(mid, "leaf");

		/* allocated diff after reparent */
		diff = mid->mem_allocated + leaf->mem_allocated;
		Assert(oldTracker->currentUsage == oldRoot->mem_allocated + diff);

		MemoryContextSetParent(mid, newRoot);
		/* check that tracker changed */
		Assert(newTracker == newRoot->memTracker);
		Assert(newTracker == mid->memTracker);
		Assert(newTracker == leaf->memTracker);
		Assert(newTracker->currentUsage == newRoot->mem_allocated + diff);
		/* check oldRoot tacker wasn't changed only recalculation */
		Assert(oldTracker == oldRoot->memTracker);
		Assert(oldTracker->currentUsage == oldRoot->mem_allocated);

		MemoryContextDelete(oldRoot);
		MemoryContextDelete(newRoot);
	}

	/*
	 * real scenario: rebind the context with a tracker root to another
	 * context and remove old parent
	 */
	{
		MemoryContext shortLived = ASetNew(NULL, "shortLived");
		MemoryContext cache = ASetNew(NULL, "cache");
		MemoryContext cxt;
		MemCxtSubtreeAllocTracker *oldCxtTracker;

		start_peak_usage_and_validate(shortLived, shortLived->mem_allocated);

		cxt = ASetNew(shortLived, "cxt");
		start_peak_usage_and_validate(cxt, cxt->mem_allocated);

		/* check that context is linked to parent group */
		Assert(cxt->memTracker->parent == shortLived->memTracker);
		Assert(shortLived->memTracker->currentUsage ==
			   shortLived->mem_allocated + cxt->mem_allocated);

		oldCxtTracker = cxt->memTracker;

		MemoryContextSetParent(cxt, cache);
		/* check used mem decreased */
		Assert(shortLived->memTracker->currentUsage == shortLived->mem_allocated);

		/*
		 * check that reparented context doesn't changed a tracker, only it's
		 * parent
		 */
		Assert(cxt->memTracker == oldCxtTracker);
		Assert(cxt->memTracker->parent == NULL);
		Assert(cxt->memTracker->currentUsage == cxt->mem_allocated);

		MemoryContextDelete(shortLived);
		MemoryContextDelete(cache);
	}

	PG_RETURN_BOOL(true);
}

Datum
check_mcxt_set_peak_space(PG_FUNCTION_ARGS)
{
	MemoryContext root = ASetNew(NULL, "root");
	MemoryContext child = ASetNew(root, "child");
	void	   *ptr;
	Size		prevRootPeak,
				childPeakAtStart,
				prevChildPeak;

	start_peak_usage_and_validate(root, root->mem_allocated + child->mem_allocated);
	start_peak_usage_and_validate(child, child->mem_allocated);
	Assert(child->memTracker->peakUsage == child->memTracker->currentUsage);
	prevRootPeak = root->memTracker->peakUsage;
	childPeakAtStart = child->memTracker->peakUsage;
	prevChildPeak = child->memTracker->peakUsage;

	/* perform a big allocation, so it can be freed by OS */
	ptr = MemoryContextAlloc(child, 10 * 1024 * 1024);
	Assert(prevRootPeak < root->memTracker->peakUsage);
	Assert(childPeakAtStart < child->memTracker->peakUsage);
	prevChildPeak = child->memTracker->peakUsage;
	prevRootPeak = root->memTracker->peakUsage;

	pfree(ptr);
	Assert(child->memTracker->currentUsage == childPeakAtStart);
	Assert(child->memTracker->peakUsage == prevChildPeak);
	Assert(root->memTracker->peakUsage == prevRootPeak);

	MemoryContextSetPeakSpace(child, 1);
	Assert(child->memTracker->peakUsage > 1);
	Assert(child->memTracker->peakUsage == childPeakAtStart);
	Assert(root->memTracker->peakUsage == prevRootPeak);

	MemoryContextDelete(root);

	PG_RETURN_BOOL(true);
}

Datum
check_no_double_substraction(PG_FUNCTION_ARGS)
{
	Size		toAlloc = 3096;

	check_no_assert_mcxt_delete(
								ASetNew(NULL, "aset"), toAlloc
		);
	check_no_assert_mcxt_delete(
								GenerationContextCreate(NULL, "gen", ALLOCSET_DEFAULT_SIZES), toAlloc
		);
	check_no_assert_mcxt_delete(
								SlabContextCreate(NULL, "slab", SLAB_DEFAULT_BLOCK_SIZE, toAlloc), toAlloc
		);

	PG_RETURN_BOOL(true);
}

Datum
check_accuracy_peak_usage_aggregation(PG_FUNCTION_ARGS)
{
	MemoryContext root = ASetNew(NULL, "root");
	MemoryContext child1 = ASetNew(root, "child1");
	MemoryContext child2 = ASetNew(root, "child2");
	int			child1Peak,
				child2Peak,
				rootPeak;
	void	   *ptr1,
			   *ptr2,
			   *ptr3;

	/* Initialize root and sibling contexts as memory accounting root */
	rootPeak = root->mem_allocated + child1->mem_allocated + child2->mem_allocated;
	start_peak_usage_and_validate(root, rootPeak);
	start_peak_usage_and_validate(child1, child1->mem_allocated);
	start_peak_usage_and_validate(child2, child2->mem_allocated);
	child1Peak = child1->memTracker->peakUsage;
	child2Peak = child2->memTracker->peakUsage;

	/*
	 * Allocate larger block at child1 and check that peak updated for both
	 * child1 and root context
	 */
	ptr1 = MemoryContextAlloc(child1, 1024 * 1024);
	Assert(child1Peak < child1->memTracker->peakUsage);
	Assert(child1->memTracker->peakUsage == child1->memTracker->currentUsage);
	Assert(rootPeak < root->memTracker->peakUsage);
	Assert(root->memTracker->peakUsage ==
		   root->mem_allocated +
		   child1->memTracker->peakUsage + child2->memTracker->peakUsage
		);
	rootPeak = root->memTracker->peakUsage;
	child1Peak = child1->memTracker->peakUsage;

	/*
	 * Allocate larger block at child2 and check that peak updated for both
	 * child2 and root context
	 */
	ptr2 = MemoryContextAlloc(child2, 2 * 1024 * 1024);
	Assert(child2Peak < child2->memTracker->peakUsage);
	Assert(child2->memTracker->currentUsage == child2->memTracker->peakUsage);
	Assert(rootPeak < root->memTracker->peakUsage);
	Assert(root->memTracker->peakUsage ==
		   root->mem_allocated +
		   child1->memTracker->peakUsage + child2->memTracker->peakUsage
		);
	rootPeak = root->memTracker->peakUsage;
	child2Peak = child2->memTracker->peakUsage;

	/*
	 * remove larger block and check that current usage for child2 decreased
	 * while peak for both root and child2 remains unchanged
	 */
	pfree(ptr2);
	Assert(child2->memTracker->peakUsage == child2Peak);
	Assert(child2->memTracker->currentUsage < child2Peak);
	Assert(root->memTracker->peakUsage == rootPeak);

	/*
	 * perform another large allocation at child1 and check it's peak updated
	 */
	ptr3 = MemoryContextAlloc(child1, 1512 * 1024);
	Assert(child1->memTracker->peakUsage > child1Peak);
	child1Peak = child1->memTracker->peakUsage;

	/* check that root peak was not updated */
	Assert(root->memTracker->peakUsage == rootPeak);
	Assert(rootPeak < child1Peak + child2Peak);

	MemoryContextDelete(root);

	PG_RETURN_BOOL(true);
}
