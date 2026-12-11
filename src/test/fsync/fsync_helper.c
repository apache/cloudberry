#include "postgres.h"
#include "funcapi.h"
#include "storage/buf_internals.h"

#ifdef PG_MODULE_MAGIC
PG_MODULE_MAGIC;
#endif

Datum dirty_buffers(PG_FUNCTION_ARGS);

/* (tablespace, database, relfilenode, block) of one dirty buffer */
#define DIRTY_BUFFERS_NATTS 4

typedef struct
{
	BufferTag  *tags;			/* tags of the buffers found dirty */
	int			ntags;
} DirtyBuffersContext;

PG_FUNCTION_INFO_V1(dirty_buffers);
Datum
dirty_buffers(PG_FUNCTION_ARGS)
{
	FuncCallContext *funcctx;
	DirtyBuffersContext *fctx;

	if (SRF_IS_FIRSTCALL())
	{
		MemoryContext oldcontext;
		TupleDesc	tupdesc;
		AttrNumber	attno;
		int			i;

		funcctx = SRF_FIRSTCALL_INIT();
		oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		tupdesc = CreateTemplateTupleDesc(DIRTY_BUFFERS_NATTS);
		attno = 1;
		TupleDescInitEntry(tupdesc, attno++, "tablespace", OIDOID, -1, 0);
		TupleDescInitEntry(tupdesc, attno++, "database", OIDOID, -1, 0);
		TupleDescInitEntry(tupdesc, attno++, "relfilenode", OIDOID, -1, 0);
		TupleDescInitEntry(tupdesc, attno++, "block", INT4OID, -1, 0);
		funcctx->tuple_desc = BlessTupleDesc(tupdesc);

		fctx = (DirtyBuffersContext *) palloc(sizeof(DirtyBuffersContext));
		fctx->tags = (BufferTag *) palloc(sizeof(BufferTag) * NBuffers);
		fctx->ntags = 0;

		/*
		 * Cloudberry: hold the buffer header spinlock while reading the
		 * state and the tag, as pg_buffercache does, so that the tag
		 * matches the dirty bit.  The snapshot is not consistent across
		 * buffers, which is fine for this test.
		 */
		for (i = 0; i < NBuffers; i++)
		{
			BufferDesc *bufHdr = GetBufferDescriptor(i);
			uint32		buf_state;

			buf_state = LockBufHdr(bufHdr);
			if ((buf_state & (BM_DIRTY | BM_JUST_DIRTIED)) != 0)
				fctx->tags[fctx->ntags++] = bufHdr->tag;
			UnlockBufHdr(bufHdr, buf_state);
		}

		funcctx->user_fctx = (void *) fctx;
		funcctx->max_calls = fctx->ntags;
		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();
	fctx = (DirtyBuffersContext *) funcctx->user_fctx;

	if (funcctx->call_cntr < funcctx->max_calls)
	{
		BufferTag  *tag = &fctx->tags[funcctx->call_cntr];
		Datum		values[DIRTY_BUFFERS_NATTS];
		bool		nulls[DIRTY_BUFFERS_NATTS];
		HeapTuple	tuple;

		values[0] = ObjectIdGetDatum(tag->spcOid);
		values[1] = ObjectIdGetDatum(tag->dbOid);
		values[2] = ObjectIdGetDatum(BufTagGetRelNumber(tag));
		values[3] = Int32GetDatum((int32) tag->blockNum);
		memset(nulls, 0, sizeof(nulls));

		tuple = heap_form_tuple(funcctx->tuple_desc, values, nulls);
		SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tuple));
	}

	SRF_RETURN_DONE(funcctx);
}
