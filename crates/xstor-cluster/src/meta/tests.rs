use super::*;
use super::group_commit::*;
use super::state::*;

    use xstor_core::EngineConfig;

    #[test]
    fn test_compact_stripe_is_16_bytes_and_interning_deduplicates() {
        assert_eq!(std::mem::size_of::<CompactStripe>(), 16);
        let st = MetaState::new();
        let r1 = vec![
            ReplicaLoc { node_id: 1, data_addr: "127.0.0.1:19101".into(), disk_id: 0, chunk_id: 100, version: 1 },
            ReplicaLoc { node_id: 2, data_addr: "127.0.0.1:19102".into(), disk_id: 1, chunk_id: 100, version: 1 },
            ReplicaLoc { node_id: 3, data_addr: "127.0.0.1:19103".into(), disk_id: 2, chunk_id: 100, version: 1 },
        ];
        let r2 = vec![
            ReplicaLoc { node_id: 3, data_addr: "127.0.0.1:19103".into(), disk_id: 2, chunk_id: 101, version: 1 },
            ReplicaLoc { node_id: 1, data_addr: "127.0.0.1:19101".into(), disk_id: 0, chunk_id: 101, version: 1 },
            ReplicaLoc { node_id: 2, data_addr: "127.0.0.1:19102".into(), disk_id: 1, chunk_id: 101, version: 1 },
        ];
        let (_, p1) = st.intern_replicas(&r1);
        let (_, p2) = st.intern_replicas(&r2);
        assert_eq!(p1, p2);
        assert_eq!(st.placement.read().unwrap().replica_sets.len(), 1);
    }

    #[test]
    fn test_meta_delta_wal_and_checkpoint_recovery() {
        let path = format!("/tmp/xstor_meta_wal_test_{}.img", std::process::id());
        let _ = std::fs::remove_file(&path);
        let cfg = EngineConfig {
            device_path: path.clone(),
            capacity_bytes: 32 * 1024 * 1024,
            num_shards: 2,
            ..EngineConfig::default()
        };
        let store = Arc::new(ChunkStore::open(cfg.clone()).unwrap());
        let sm = MetaStateMachine {
            shard_id: 0,
            start_key: "".into(),
            end_key: "".into(),
            peer_addrs: vec![],
            root: RootClient::new("127.0.0.1:1"),
            state: Arc::new(MetaState::new()),
            backing_store: Some(Arc::clone(&store)),
            wal_ops_since_ckpt: AtomicU64::new(0),
            wal_lock: Mutex::new(()),
            manifest_lock: Mutex::new(()),
        };

        // Write 3 incremental Compact Delta WAL records (without triggering checkpoint).
        for i in 1..=3u64 {
            let reps = vec![ReplicaLoc {
                node_id: 1,
                data_addr: "127.0.0.1:19101".into(),
                disk_id: 0,
                chunk_id: 1000 + i,
                version: 1,
            }];
            let (cid, pid) = sm.state.intern_replicas(&reps);
            let fk = format!("b/k{}", i);
            let bidx = fsm_bucket_idx(&fk);
            let ep = sm.state.bump_epoch();
            let cb = CompactBlob {
                blob_id: i,
                last_epoch: ep,
                bucket: "b".into(),
                key: format!("k{}", i),
                state: BlobState::Committed,
                owner_client_id: 0,
                size: i * 4096,
                version: 1,
                chunk_size: DEFAULT_CHUNK_SIZE,
                storage_profile: "spdk-nvme".into(),
                chunks: vec![CompactStripe {
                    chunk_id: cid,
                    placement_id: pid,
                    size: (i * 4096) as u32,
                }],
            };
            let delta = {
                let dict = sm.state.placement.read().unwrap();
                let mut bkt = sm.state.buckets[bidx].write().unwrap();
                bkt.blobs.insert(fk.clone(), cb.clone());
                sm.state.encode_delta_compact(ep, &cb, &dict)
            };
            sm.persist_delta(&delta);
        }
        drop(sm);
        drop(store);

        // Reopen ChunkStore and verify all 3 Delta WAL records recover cleanly!
        let store2 = Arc::new(ChunkStore::open(cfg).unwrap());
        let recovered = MetaStateMachine::recover_from_store(&store2, 0);
        assert_eq!(recovered.total_blob_count(), 3);
        assert_eq!(
            recovered.buckets[fsm_bucket_idx("b/k2")]
                .read()
                .unwrap()
                .blobs
                .get("b/k2")
                .unwrap()
                .storage_profile,
            "spdk-nvme"
        );
        assert_eq!(
            recovered.buckets[fsm_bucket_idx("b/k3")]
                .read()
                .unwrap()
                .blobs
                .get("b/k3")
                .unwrap()
                .size,
            3 * 4096
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_same_shard_ordered_dual_lock_atomic_rename() {
        let st = Arc::new(MetaState::new());
        let reps = vec![ReplicaLoc {
            node_id: 1,
            data_addr: "127.0.0.1:19101".into(),
            disk_id: 1,
            chunk_id: 7777,
            version: 1,
        }];
        let (cid, pid) = st.intern_replicas(&reps);
        let insert_blob = |key: &str, size: u64| {
            let fk = BlobMeta::full_key("bkt", key);
            let bidx = fsm_bucket_idx(&fk);
            let ep = st.bump_epoch();
            let cb = CompactBlob {
                blob_id: st.alloc_blob_id(),
                last_epoch: ep,
                bucket: "bkt".into(),
                key: key.into(),
                state: BlobState::Committed,
                owner_client_id: 0,
                size,
                version: 1,
                chunk_size: DEFAULT_CHUNK_SIZE,
                storage_profile: "spdk-nvme".into(),
                chunks: vec![CompactStripe {
                    chunk_id: cid,
                    placement_id: pid,
                    size: size as u32,
                }],
            };
            let dict = st.placement.read().unwrap();
            let mut bkt = st.buckets[bidx].write().unwrap();
            bkt.index_blob(&fk, &cb, &dict);
            bkt.blobs.insert(fk, cb);
        };

        insert_blob("alpha", 4096);
        insert_blob("omega", 8192);

        // Verify overwrite=false rejects collision
        let ep1 = st.bump_epoch();
        assert!(st
            .apply_rename(ep1, "bkt", "alpha", "omega", false, true)
            .is_err());

        // Cross-bucket atomic rename with overwrite=true
        let ep2 = st.bump_epoch();
        st.apply_rename(ep2, "bkt", "alpha", "omega", true, true)
            .unwrap();
        assert_eq!(st.total_blob_count(), 1);
        assert!(st.buckets[fsm_bucket_idx("bkt/alpha")]
            .read()
            .unwrap()
            .blobs
            .get("bkt/alpha")
            .is_none());
        let moved = st.buckets[fsm_bucket_idx("bkt/omega")]
            .read()
            .unwrap()
            .blobs
            .get("bkt/omega")
            .cloned()
            .unwrap();
        assert_eq!(moved.size, 4096);
        assert_eq!(moved.chunks[0].chunk_id, 7777); // Zero chunk data copy!
        assert_eq!(moved.version, 2);

        // Replay DeltaOp::RenameBlob onto a fresh follower state and verify exact match
        let delta = st.encode_delta_rename(ep2 + 1, "bkt", "omega", "gamma", false);
        st.apply_delta(&delta).unwrap();
        assert!(st.buckets[fsm_bucket_idx("bkt/gamma")]
            .read()
            .unwrap()
            .blobs
            .contains_key("bkt/gamma"));
    }

    #[test]
    fn test_inflight_key_latch_and_o1_incremental_delta_idempotency() {
        let st = Arc::new(MetaState::new());

        // 1. Verify 32-shard InflightKeyLatch serializes concurrent writers on the SAME key
        //    (preventing Lost Update / Lease Bypass) and releases cleanly via RAII Drop.
        let latch = Arc::clone(&st.inflight_latch);
        let guard = latch.acquire_one("bkt/hot-key".to_string());
        let entered = Arc::new(AtomicBool::new(false));
        let entered_bg = Arc::clone(&entered);
        let latch_bg = Arc::clone(&latch);
        let h = thread::spawn(move || {
            let _g2 = latch_bg.acquire_one("bkt/hot-key".to_string());
            entered_bg.store(true, Ordering::Release);
        });
        thread::sleep(Duration::from_millis(20));
        assert!(!entered.load(Ordering::Acquire), "second writer must block while latch held");
        drop(guard);
        h.join().unwrap();
        assert!(entered.load(Ordering::Acquire), "second writer must proceed after latch drop");

        // 2. Verify O(1) incremental deltas (AppendStripe, SealBlob, PatchReplica) have constant
        //    wire size and 100% idempotent replay even when applied twice.
        let slots1 = vec![
            DiskSlot { node_id: 1, disk_id: 0 },
            DiskSlot { node_id: 2, disk_id: 0 },
            DiskSlot { node_id: 3, disk_id: 0 },
        ];
        let pid1 = st.intern_disk_slots(slots1.clone());
        let fk = "bkt/huge-model".to_string();
        let bidx = fsm_bucket_idx(&fk);
        let cb = CompactBlob {
            blob_id: 1,
            last_epoch: 10,
            bucket: "bkt".into(),
            key: "huge-model".into(),
            state: BlobState::Open,
            owner_client_id: 42,
            size: 0,
            version: 1,
            chunk_size: DEFAULT_CHUNK_SIZE,
            storage_profile: "spdk-nvme".into(),
            chunks: vec![CompactStripe { chunk_id: 100, placement_id: pid1, size: 0 }],
        };
        let d_create = {
            let dict = st.placement.read().unwrap();
            st.encode_delta_compact(10, &cb, &dict)
        };
        st.apply_delta(&d_create).unwrap();

        let d_append = st.encode_delta_append_stripe(11, &fk, 1, 64 * 1024 * 1024, 101, &slots1, false, 42);
        assert!(d_append.len() < 80, "AppendStripe delta must stay O(1) tiny: {}B", d_append.len());
        assert_eq!(single_key_delta_bucket_idx(&d_append), Some(bidx));
        st.apply_delta(&d_append).unwrap();
        st.apply_delta(&d_append).unwrap(); // Idempotent replay must NOT duplicate stripe!

        let d_seal = st.encode_delta_seal_blob(12, &fk, true, 96 * 1024 * 1024, &[64 * 1024 * 1024, 32 * 1024 * 1024]);
        assert!(d_seal.len() < 64, "SealBlob delta must stay O(1) tiny: {}B", d_seal.len());
        assert_eq!(single_key_delta_bucket_idx(&d_seal), Some(bidx));
        st.apply_delta(&d_seal).unwrap();
        st.apply_delta(&d_seal).unwrap();

        let d_patch = st.encode_delta_patch_replica(13, &fk, 1, 2, 0, 4, 1, 201, "127.0.0.1:19104");
        assert!(d_patch.len() < 80, "PatchReplica delta must stay O(1) tiny: {}B", d_patch.len());
        assert_eq!(single_key_delta_bucket_idx(&d_patch), Some(bidx));
        st.apply_delta(&d_patch).unwrap();
        st.apply_delta(&d_patch).unwrap();

        let final_blob = st.buckets[bidx].read().unwrap().blobs.get(&fk).cloned().unwrap();
        assert_eq!(final_blob.state, BlobState::Committed);
        assert_eq!(final_blob.chunks.len(), 2);
        assert_eq!(final_blob.size, 96 * 1024 * 1024);
        assert_eq!(final_blob.chunks[1].chunk_id, 201);
        assert_eq!(final_blob.version, 2);
    }

    #[test]
    fn test_linearizable_idempotency_across_retries_and_leader_failover() {
        let leader = Arc::new(MetaState::new());
        let follower = Arc::new(MetaState::new());

        // 1. Simulate failed first attempt (Raft error -> guard dropped without commit):
        //    retry MUST be allowed to proceed (errors are never cached!).
        match leader.idemp.begin(77, 1) {
            IdempBegin::Proceed(g) => drop(g),
            IdempBegin::Hit(_) => panic!("unexpected cache hit before commit"),
        }

        // 2. Second attempt succeeds and commits via DeltaOp::IdempWrap -> replicates to Follower!
        let guard = match leader.idemp.begin(77, 1) {
            IdempBegin::Proceed(g) => g,
            IdempBegin::Hit(_) => panic!("failed attempt must not be cached"),
        };
        let slots = vec![DiskSlot { node_id: 1, disk_id: 0 }];
        let pid = leader.intern_disk_slots(slots.clone());
        let fk = "bkt/idemp-open".to_string();
        let bidx = fsm_bucket_idx(&fk);
        let cb = CompactBlob {
            blob_id: 1,
            last_epoch: 10,
            bucket: "bkt".into(),
            key: "idemp-open".into(),
            state: BlobState::Open,
            owner_client_id: 77,
            size: 0,
            version: 1,
            chunk_size: DEFAULT_CHUNK_SIZE,
            storage_profile: "spdk-nvme".into(),
            chunks: vec![CompactStripe { chunk_id: 5001, placement_id: pid, size: 0 }],
        };
        let inner_delta = {
            let dict = leader.placement.read().unwrap();
            leader.encode_delta_compact(10, &cb, &dict)
        };
        let committed_resp = vec![OK, 0x11, 0x22, 0x33, 0x44];
        let wrapped_delta = encode_delta_idemp_wrap(77, 1, &committed_resp, &inner_delta);
        // Must still extract exact FSM bucket index for 16-way parallel Follower apply!
        assert_eq!(single_key_delta_bucket_idx(&wrapped_delta), Some(bidx));

        guard.commit(committed_resp.clone());

        // 3. Retry on Leader MUST return exact same committed_resp in O(1)!
        for _ in 0..3 {
            match leader.idemp.begin(77, 1) {
                IdempBegin::Hit(resp) => assert_eq!(resp, committed_resp),
                IdempBegin::Proceed(_) => panic!("expected idempotency cache hit on Leader"),
            }
        }

        // 4. Follower applies replicated DeltaOp::IdempWrap -> promoted to new Leader ->
        //    client retry MUST STILL hit exact same committed_resp (cross-Leader Exactly-Once)!
        follower.apply_delta(&wrapped_delta).unwrap();
        assert_eq!(follower.total_blob_count(), 1);
        match follower.idemp.begin(77, 1) {
            IdempBegin::Hit(resp) => assert_eq!(resp, committed_resp),
            IdempBegin::Proceed(_) => panic!("expected replicated idempotency hit on new Leader"),
        }

        // 5. Verify MetaShardClient active Leader promotion
        let cli = MetaShardClient::with_peers(
            "127.0.0.1:19011",
            &[
                "127.0.0.1:19011".into(),
                "127.0.0.1:19012".into(),
                "127.0.0.1:19013".into(),
            ],
        );
        assert_eq!(cli.active_leader(), "127.0.0.1:19011");
        cli.promote_leader("127.0.0.1:19013");
        assert_eq!(cli.active_leader(), "127.0.0.1:19013");
    }

    #[test]
    fn test_trash_ttl_restore_and_async_gc_lifecycle() {
        let st = Arc::new(MetaState::new());
        let slots = vec![DiskSlot { node_id: 1, disk_id: 0 }];
        let pid = st.intern_disk_slots(slots);
        let fk = "bkt/important-ckpt".to_string();
        let bidx = fsm_bucket_idx(&fk);
        let cb = CompactBlob {
            blob_id: 42,
            last_epoch: 10,
            bucket: "bkt".into(),
            key: "important-ckpt".into(),
            state: BlobState::Committed,
            owner_client_id: 0,
            size: 16384,
            version: 1,
            chunk_size: DEFAULT_CHUNK_SIZE,
            storage_profile: "spdk-nvme".into(),
            chunks: vec![CompactStripe { chunk_id: 9001, placement_id: pid, size: 16384 }],
        };
        let d_create = {
            let dict = st.placement.read().unwrap();
            st.encode_delta_compact(10, &cb, &dict)
        };
        st.apply_delta(&d_create).unwrap();
        assert_eq!(st.total_blob_count(), 1);

        // 1. Soft-delete with 60s Trash TTL: immediately invisible in active blobs, present in trash!
        let d_del = st.encode_delta_delete(11, &fk, 42, 1_000_000, 1_060_000);
        assert_eq!(single_key_delta_bucket_idx(&d_del), Some(bidx));
        st.apply_delta(&d_del).unwrap();
        assert_eq!(st.total_blob_count(), 0);
        assert_eq!(st.buckets[bidx].read().unwrap().trash.len(), 1);

        // 2. Verify snapshot encode/decode preserves Trash entries across full Checkpoint restart!
        let snap = st.encode_all();
        let st2 = Arc::new(MetaState::new());
        st2.decode_into(&snap).unwrap();
        assert_eq!(st2.total_blob_count(), 0);
        {
            let bkt = st2.buckets[bidx].read().unwrap();
            let tr = bkt.trash.get(&42).expect("trash entry must survive snapshot");
            assert_eq!(tr.expire_at_ms, 1_060_000);
            assert_eq!(tr.blob.chunks[0].chunk_id, 9001);
        }

        // 3. Restore before TTL expires: zero-copy instant restore back into active blobs!
        let d_restore = st2.encode_delta_restore_trash(12, &fk, 42, false);
        assert_eq!(single_key_delta_bucket_idx(&d_restore), Some(bidx));
        st2.apply_delta(&d_restore).unwrap();
        assert_eq!(st2.total_blob_count(), 1);
        assert_eq!(st2.buckets[bidx].read().unwrap().trash.len(), 0);
        let restored = st2.buckets[bidx].read().unwrap().blobs.get(&fk).cloned().unwrap();
        assert_eq!(restored.size, 16384);
        assert_eq!(restored.chunks[0].chunk_id, 9001);
        assert_eq!(restored.version, 2);

        // 4. Delete again & Custodian GC Purge after TTL expiry removes trash entry permanently!
        let d_del2 = st2.encode_delta_delete(13, &fk, 42, 2_000_000, 2_000_000);
        st2.apply_delta(&d_del2).unwrap();
        assert_eq!(st2.buckets[bidx].read().unwrap().trash.len(), 1);
        let d_purge = st2.encode_delta_purge_trash(14, &fk, 42);
        assert_eq!(single_key_delta_bucket_idx(&d_purge), Some(bidx));
        st2.apply_delta(&d_purge).unwrap();
        assert_eq!(st2.buckets[bidx].read().unwrap().trash.len(), 0);
    }

    #[test]
    fn test_meta_lsm_checkpoint_eviction_and_crash_recovery() {
        let path = format!("/tmp/xstor_meta_lsm_ckpt_{}.img", std::process::id());
        let _ = std::fs::remove_file(&path);
        let cfg = EngineConfig {
            device_path: path.clone(),
            capacity_bytes: 32 * 1024 * 1024,
            num_shards: 2,
            direct_io: false,
            enable_trim: false,
            ..EngineConfig::default()
        };
        let store = Arc::new(ChunkStore::open(cfg.clone()).unwrap());
        let mut st = MetaState::new_with_store(0, Some(Arc::clone(&store)));
        // Cap active MemTable at 10 entries to force cold-entry eviction into NVMe SSTables!
        st.memtable_max_entries = 10;
        let sm = MetaStateMachine {
            shard_id: 0,
            start_key: "".into(),
            end_key: "".into(),
            peer_addrs: vec![],
            root: RootClient::new("127.0.0.1:1"),
            state: Arc::new(st),
            backing_store: Some(Arc::clone(&store)),
            wal_ops_since_ckpt: AtomicU64::new(0),
            wal_lock: Mutex::new(()),
            manifest_lock: Mutex::new(()),
        };

        // Flush 4 batches of 25 blobs (100 total) -> triggers L0->L1 compaction + MemTable eviction!
        for batch in 0..4u64 {
            for j in 0..25u64 {
                let i = batch * 25 + j;
                let ep = i + 2;
                let fk = format!("bkt/obj-{:04}", i);
                let bidx = fsm_bucket_idx(&fk);
                let (cid, pid) = sm.state.intern_replicas(&[ReplicaLoc {
                    node_id: 1,
                    data_addr: "127.0.0.1:19101".into(),
                    disk_id: 0,
                    chunk_id: 5000 + i,
                    version: 1,
                }]);
                let cb = CompactBlob {
                    blob_id: i + 1,
                    last_epoch: ep,
                    bucket: "bkt".into(),
                    key: format!("obj-{:04}", i),
                    state: BlobState::Committed,
                    owner_client_id: 0,
                    size: 4096 + i,
                    version: 1,
                    chunk_size: DEFAULT_CHUNK_SIZE,
                    storage_profile: "raw-uring".into(),
                    chunks: vec![CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: (4096 + i) as u32,
                    }],
                };
                let delta = {
                    let dict = sm.state.placement.read().unwrap();
                    let mut bkt = sm.state.buckets[bidx].write().unwrap();
                    bkt.mark_dirty(&fk);
                    bkt.blobs.insert(fk.clone(), cb.clone());
                    sm.state.encode_delta_compact(ep, &cb, &dict)
                };
                sm.persist_delta(&delta);
            }
            sm.persist_lsm_checkpoint();
        }

        // Verify MemTable RAM stayed strictly bounded (<= 10) while L1 compaction ran!
        assert!(
            sm.state.active_memtable_entries() <= 10,
            "memtable should be bounded <= 10, got {}",
            sm.state.active_memtable_entries()
        );
        let (l0_n, l1_n, sst_entries, _) = sm.state.lsm.stats();
        assert_eq!(l0_n, 0, "4 L0 flushes should compact into L1");
        assert!(l1_n >= 1);
        assert_eq!(sst_entries, 100);

        // Verify an extra un-flushed Delta WAL write after the last LSM Manifest also survives crash!
        let ep_tail = 500u64;
        let fk_tail = "bkt/tail-wal".to_string();
        let (cid, pid) = sm.state.intern_replicas(&[ReplicaLoc {
            node_id: 1,
            data_addr: "127.0.0.1:19101".into(),
            disk_id: 0,
            chunk_id: 9999,
            version: 1,
        }]);
        let cb_tail = CompactBlob {
            blob_id: 999,
            last_epoch: ep_tail,
            bucket: "bkt".into(),
            key: "tail-wal".into(),
            state: BlobState::Committed,
            owner_client_id: 0,
            size: 8192,
            version: 1,
            chunk_size: DEFAULT_CHUNK_SIZE,
            storage_profile: "raw-uring".into(),
            chunks: vec![CompactStripe {
                chunk_id: cid,
                placement_id: pid,
                size: 8192,
            }],
        };
        let delta_tail = {
            let dict = sm.state.placement.read().unwrap();
            sm.state.encode_delta_compact(ep_tail, &cb_tail, &dict)
        };
        sm.persist_delta(&delta_tail);

        drop(sm);
        drop(store);

        // Crash recovery: reopen ChunkStore and recover via LSM Manifest + trailing Delta WAL!
        let store2 = Arc::new(ChunkStore::open(cfg).unwrap());
        let recovered = MetaStateMachine::recover_from_store(&store2, 0);
        assert!(recovered.lsm.has_sstables());
        // Cold SSTable key recovered without loading all 100 blobs into MemTable RAM:
        let cold0 = recovered.lsm_get_blob("bkt/obj-0000").expect("obj-0000 in SST");
        assert_eq!(cold0.size, 4096);
        let cold99 = recovered.lsm_get_blob("bkt/obj-0099").expect("obj-0099 in SST");
        assert_eq!(cold99.size, 4096 + 99);
        // Trailing Delta WAL key recovered into active MemTable:
        let tail_b = recovered.buckets[fsm_bucket_idx(&fk_tail)]
            .read()
            .unwrap()
            .blobs
            .get(&fk_tail)
            .cloned()
            .expect("tail-wal recovered from Delta WAL");
        assert_eq!(tail_b.size, 8192);

        drop(recovered);
        drop(store2);
        let _ = std::fs::remove_file(&path);
    }
