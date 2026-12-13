#!/usr/bin/env python3
"""Seed MongoDB shards with N posts so the post-service has data to read.
Each shard s holds documents with id % num_mongo == s (consistent with service.cpp sharding).

Env:
  MONGO_HOSTS   comma list, e.g. mongo1,mongo2
  NUM_POSTS     total posts across all shards (default 50000)
  BODY_SIZE     bytes of synthetic body per post (default 256)
"""
import os, sys, time, random, string
from pymongo import MongoClient

MONGO_HOSTS = os.environ.get("MONGO_HOSTS", "mongo1")
NUM_POSTS   = int(os.environ.get("NUM_POSTS", "50000"))
BODY_SIZE   = int(os.environ.get("BODY_SIZE", "256"))

def body():
    alphabet = string.ascii_letters + string.digits + " "
    return "".join(random.choice(alphabet) for _ in range(BODY_SIZE))

def main():
    hosts = [h.strip() for h in MONGO_HOSTS.split(",") if h.strip()]
    if not hosts:
        print("no mongo hosts"); sys.exit(1)
    clients = [MongoClient(f"mongodb://{h}:27017", serverSelectionTimeoutMS=5000) for h in hosts]
    # wait up to 30s for each
    for h, c in zip(hosts, clients):
        for _ in range(30):
            try: c.admin.command("ping"); break
            except Exception: time.sleep(1)
        else:
            print(f"mongo {h} unreachable"); sys.exit(1)
    print(f"seeding {NUM_POSTS} posts across {len(hosts)} mongo shards (body={BODY_SIZE}B)")
    random.seed(42)
    # drop old
    for c in clients:
        c.social.posts.delete_many({})
    # insert per-shard
    batch = {h: [] for h in range(len(clients))}
    BATCHSZ = 2000
    inserted = 0
    for pid in range(1, NUM_POSTS + 1):
        s = pid % len(clients)
        batch[s].append({"id": pid, "body": body()})
        if len(batch[s]) >= BATCHSZ:
            clients[s].social.posts.insert_many(batch[s])
            inserted += len(batch[s]); batch[s] = []
            if inserted % 10000 == 0:
                print(f"  inserted {inserted}/{NUM_POSTS}", flush=True)
    for s in range(len(clients)):
        if batch[s]:
            clients[s].social.posts.insert_many(batch[s]); inserted += len(batch[s])
    # indexes
    for c in clients:
        c.social.posts.create_index("id", unique=True)
    print(f"seeding done: {inserted} posts, index on 'id' created")
    for h, c in zip(hosts, clients):
        print(f"  {h}: {c.social.posts.count_documents({})} docs")

if __name__ == "__main__":
    main()
