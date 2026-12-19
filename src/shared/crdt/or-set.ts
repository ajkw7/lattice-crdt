/**
 * Observed-Remove Set (Add-Wins, out-of-order safe).
 *
 * Each add attaches a unique tag. A remove only removes the specific tags
 * observed at the time of removal and records them in `tombstones` so that
 * out-of-order deliveries (remove arriving before add) still converge.
 * Concurrent adds create distinct tags and therefore win over removes.
 */
export class OrSet {
  private readonly entries = new Map<string, Set<string>>();
  private readonly tombstones = new Set<string>();

  applyAdd(value: string, tag: string): boolean {
    if (this.tombstones.has(tag)) {
      return false;
    }
    let tags = this.entries.get(value);
    if (!tags) {
      tags = new Set<string>();
      this.entries.set(value, tags);
    }
    if (tags.has(tag)) {
      return false;
    }
    tags.add(tag);
    return true;
  }

  applyRemove(value: string, observedTags: readonly string[]): boolean {
    let changed = false;
    const tags = this.entries.get(value);

    for (const tag of observedTags) {
      if (!this.tombstones.has(tag)) {
        this.tombstones.add(tag);
        changed = true;
      }
      if (tags && tags.delete(tag)) {
        changed = true;
      }
    }

    if (tags && tags.size === 0) {
      this.entries.delete(value);
    }
    return changed;
  }

  getTags(value: string): string[] {
    const tags = this.entries.get(value);
    return tags ? Array.from(tags).sort() : [];
  }

  has(value: string): boolean {
    const tags = this.entries.get(value);
    return Boolean(tags && tags.size > 0);
  }

  values(): string[] {
    const result: string[] = [];
    for (const [value, tags] of this.entries.entries()) {
      if (tags.size > 0) {
        result.push(value);
      }
    }
    return result.sort();
  }

  stats(): { elementCount: number; activeTagCount: number; tombstoneCount: number } {
    let activeTagCount = 0;
    for (const tags of this.entries.values()) {
      activeTagCount += tags.size;
    }
    return {
      elementCount: this.entries.size,
      activeTagCount,
      tombstoneCount: this.tombstones.size
    };
  }
}
