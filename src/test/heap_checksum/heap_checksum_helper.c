/*-------------------------------------------------------------------------
*
* heap_checksum_helper.c
*
* IDENTIFICATION
*	src/test/heap_checksum/heap_checksum_helper.c
*--------------------------------------------------------------------------
*/
#include "postgres.h"

#include "access/xlogutils.h"
#include "fmgr.h"
#include "storage/bufmgr.h"
#include "storage/smgr.h"

#ifdef PG_MODULE_MAGIC
PG_MODULE_MAGIC;
#endif

Datum invalidate_buffers(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(invalidate_buffers);
Datum
invalidate_buffers(PG_FUNCTION_ARGS)
{
	RelFileLocator rlocator;
	SMgrRelation reln;
	ForkNumber	forknum = MAIN_FORKNUM;
	BlockNumber firstDelBlock = 0;

	rlocator.spcOid = PG_GETARG_OID(0);
	rlocator.dbOid = PG_GETARG_OID(1);
	rlocator.relNumber = (RelFileNumber) PG_GETARG_INT64(2);

	Assert(!InRecovery);		/* can't be used in recovery mode */

	/*
	 * Cloudberry: drop every buffer of the relation's main fork, so that the
	 * next read comes from the (corrupted) file on disk.  Dirty buffers are
	 * discarded, not written, so callers checkpoint first.  Use smgropen()
	 * rather than a hand-built SMgrRelationData: DropRelationBuffers() also
	 * reads the cached fork sizes.  The test only corrupts heap and index
	 * files, so the md storage manager is the right one.
	 */
	reln = smgropen(rlocator, InvalidBackendId, SMGR_MD, NULL);
	DropRelationBuffers(reln, &forknum, 1, &firstDelBlock);

	PG_RETURN_BOOL(true);
}
