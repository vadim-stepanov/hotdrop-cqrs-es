import { Inject, Injectable } from "@nestjs/common";
import type { Collection, Db } from "mongodb";
import { READ_DB } from "./mongo.module";

// Persisted position of a $all catch-up subscription (the projector and the process manager
// each keep their own). On boot a subscriber resumes from here, so it neither rebuilds from
// zero nor misses events. Positions are bigints — stored as strings since BSON has no bigint.

export interface Checkpoint {
  commit: bigint;
  prepare: bigint;
}

interface CheckpointDoc {
  _id: string;
  commit: string;
  prepare: string;
}

@Injectable()
export class CheckpointStore {
  private readonly checkpoints: Collection<CheckpointDoc>;

  constructor(@Inject(READ_DB) db: Db) {
    this.checkpoints = db.collection<CheckpointDoc>("checkpoints");
  }

  async load(name: string): Promise<Checkpoint | null> {
    const doc = await this.checkpoints.findOne({ _id: name });
    return doc ? { commit: BigInt(doc.commit), prepare: BigInt(doc.prepare) } : null;
  }

  async save(name: string, position: Checkpoint): Promise<void> {
    await this.checkpoints.updateOne(
      { _id: name },
      { $set: { commit: position.commit.toString(), prepare: position.prepare.toString() } },
      { upsert: true },
    );
  }
}
