
#include "postgres_fe.h"
#ifndef USE_INTERNAL_FTS
#include "fts_etcd.h"
#include "postmaster/fts_comm.h"
#include "common/etcdutils.h"
#include "fe_utils/log.h"
#include <pthread.h>
#include <stdio.h>
#include <time.h>
#include <unistd.h>

static etcdlib_t *etcdlib;
static char *fts_dump_file_key = NULL;
static etcdlib_endpoint_t fts_etcd_endpoints[GP_ETCD_ENDPOINTS_NUM] = {0};
static int fts_etcd_endpoints_num = 0;
static char *fts_standby_promote_ready_key=NULL;
extern const char *progname;

/*
 * Cloudberry: serializes the use of the etcd connection by the main thread and
 * the thread that renews the lease of the FTS lock.  Hold it only for a
 * request to etcd, and not for a whole probe round: a round can take longer
 * than the lease lasts, for example when a primary does not respond.
 */
static pthread_mutex_t etcd_update_lock = PTHREAD_MUTEX_INITIALIZER;

/*
 * Cloudberry: when the lease of the FTS lock expires, by the monotonic clock
 * of this host.  Another gpfts can get the lock then, so this one must neither
 * promote a segment nor store a configuration, even if it cannot reach etcd to
 * find out.  A mutex of its own protects this, because requests to etcd can
 * take long.
 */
static pthread_mutex_t fts_lock_state = PTHREAD_MUTEX_INITIALIZER;
static bool fts_lock_required = false;
static time_t fts_lock_valid_until = 0;

/*
 * Cloudberry: when the main thread must have made progress, or 0.  Renewing the
 * lease of a gpfts that hangs would keep all others from taking over.
 */
static time_t fts_progress_deadline = 0;

static time_t
monotonicSeconds(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec;
}

/* From now on, holdsFTSLock() checks the lock.  One round (-A) runs without. */
void
requireFTSLock(void)
{
    fts_lock_required = true;
    etcdlib_allow_write_retry = holdsFTSLock;
}

bool
holdsFTSLock(void)
{
    bool res;

    if (!fts_lock_required)
        return true;
    pthread_mutex_lock(&fts_lock_state);
    res = monotonicSeconds() < fts_lock_valid_until;
    pthread_mutex_unlock(&fts_lock_state);
    return res;
}

/* The main thread calls this again within so many seconds, unless it hangs. */
void
expectFTSProgress(int seconds)
{
    pthread_mutex_lock(&fts_lock_state);
    fts_progress_deadline = monotonicSeconds() + seconds;
    pthread_mutex_unlock(&fts_lock_state);
}

bool
initETCD(char *etcd_endpoints, const char *etcd_namespace, const char *etcd_account_id, const char *etcd_cluster_id)
{
    bool isEtcdKeyConfigured = false;
    etcdlib_endpoint_t *petcd_endpoints = fts_etcd_endpoints;
    fts_dump_file_key = (char *)palloc0(sizeof(char)*GP_ETCD_KEY_LEN);
    isEtcdKeyConfigured = generateGPSegConfigKey(fts_dump_file_key, etcd_namespace, etcd_account_id,
                                                  etcd_cluster_id, etcd_endpoints, petcd_endpoints, &fts_etcd_endpoints_num);
    if (!isEtcdKeyConfigured)
    {
        cbdb_log_error("Invalid etcd settings, at most %d endpoints are supported.", GP_ETCD_ENDPOINTS_NUM);
        return false;
    }
    Assert(fts_dump_file_key[0] != '\0');
    fts_standby_promote_ready_key = (char *)palloc0(sizeof(char)*GP_ETCD_KEY_LEN);
    generateGPFtsPromoteReadyKey(fts_standby_promote_ready_key, etcd_namespace, etcd_account_id, etcd_cluster_id);
    Assert(fts_standby_promote_ready_key[0] != '\0');
    cbdb_log_info("initETCD susscessfully with fts_dump_file_key:%s.", fts_dump_file_key);
    etcdlib = etcdlib_create(petcd_endpoints, fts_etcd_endpoints_num, 0);
    return etcdlib != NULL;
}

void
destoryETCD(void)
{
    etcdlib_destroy(etcdlib);
    if (fts_dump_file_key)
    {
        pfree(fts_dump_file_key);
        fts_dump_file_key = NULL;
    }
    for (int i = 0; i < fts_etcd_endpoints_num; i++)
    {
	if (fts_etcd_endpoints[i].etcd_host)
	{
		pfree(fts_etcd_endpoints[i].etcd_host);
		fts_etcd_endpoints[i].etcd_host = NULL;
	}
    }
}

int
readFTSDumpFromETCD(char ** value)
{
    int res;

    pthread_mutex_lock(&etcd_update_lock);
    res = etcdlib_get(etcdlib, fts_dump_file_key, value, NULL);
    pthread_mutex_unlock(&etcd_update_lock);
    return res;
}

int
writeFTSDumpFromETCD(char * value)
{
    int res;

    pthread_mutex_lock(&etcd_update_lock);
    if (!holdsFTSLock())
    {
        pthread_mutex_unlock(&etcd_update_lock);
        cbdb_log_error("not storing the segment configuration: the FTS lock expired.");
        return ETCDLIB_RC_LEASE_EXPIRED;
    }
    res = etcdlib_set(etcdlib, fts_dump_file_key, value, 0, false);
    pthread_mutex_unlock(&etcd_update_lock);
    return res;
}

int
delFTSInfoFromETCD(void)
{
    return etcdlib_del(etcdlib, fts_dump_file_key);
}

/*
 * Returns ETCDLIB_RC_LEASE_EXPIRED if the lock is lost, and another error if
 * the request failed, so that it can be tried again.
 */
int
renewFTSLeaseFromETCD(long long lease, int lease_timeout)
{
    int res;
    time_t start;

    Assert(lease != 0);

    pthread_mutex_lock(&fts_lock_state);
    if (fts_progress_deadline != 0 && monotonicSeconds() > fts_progress_deadline)
    {
        fts_lock_valid_until = 0;
        pthread_mutex_unlock(&fts_lock_state);
        cbdb_log_error("giving up the FTS lock: the probes make no progress.");
        return ETCDLIB_RC_LEASE_EXPIRED;
    }
    pthread_mutex_unlock(&fts_lock_state);

    pthread_mutex_lock(&etcd_update_lock);
    start = monotonicSeconds();
    res = etcdlib_renew_lease(etcdlib, lease);
    pthread_mutex_unlock(&etcd_update_lock);

    pthread_mutex_lock(&fts_lock_state);
    if (res == ETCDLIB_RC_OK)
        fts_lock_valid_until = start + lease_timeout;
    else if (res == ETCDLIB_RC_LEASE_EXPIRED)
        fts_lock_valid_until = 0;
    pthread_mutex_unlock(&fts_lock_state);
    return res;
}

bool
getFTSLockFromETCD(const char *key, char **lock, long long *lease, int lease_timeout, char *hostname, char *hostnamekey)
{
    int rc;

    Assert((key != NULL) && (strcmp(key, "") != 0));
    Assert((hostname != NULL) && (strcmp(hostname, "") != 0));
    Assert(lease != NULL);

    rc = etcdlib_grant_lease(etcdlib, lease, lease_timeout);
    if (rc != 0)
    {
        cbdb_log_fatal("FTS getFTSLockFromETCD failed to generate lease for lock rc: %d.", rc);
        return false;
    }

    rc = etcdlib_lock(etcdlib, key, *lease, lock);
    if (rc != 0)
    {
        cbdb_log_warning("FTS getFTSLockFromETCD failed to get FTS lock rc: %d.", rc);
        return false;
    }

    if (*lock == NULL)
    {
        cbdb_log_fatal("FTS getFTSLockFromETCD could not retrieve FTS lock and wating as standby node.");
        return false;
    }
    else
    {
	rc = etcdlib_set(etcdlib, hostnamekey, hostname, 0, false);
	if (rc != 0)
	{
             cbdb_log_fatal("FTS getFTSLockFromETCD failed to set hostname key for node: %s.", hostname);
             return false;
	}
	cbdb_log_info("FTS getFTSLockFromETCD successfully retrieve FTS lock: %s, lease: %lld, %s to be promoted as primary work node.", *lock, *lease, hostname);
    }

    return true;
}

int
readStandbyPromoteReadyFromETCD(char ** value)
{
    return etcdlib_get(etcdlib, fts_standby_promote_ready_key, value, NULL);
}

#endif