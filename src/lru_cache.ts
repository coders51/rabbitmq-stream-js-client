import { SimpleStringCache } from "./cache"

export class LruCache implements SimpleStringCache {
  private readonly entries = new Map<string, string>()
  private readonly maxSize: number

  /**
   * Creates a new LRU cache with the specified maximum size.
   * Fractional maxSize values are floored.
   * @param maxSize When 0 (or a fraction below 1), the cache is disabled. When Infinity, the cache is unbounded.
   * @throws RangeError when maxSize is negative or NaN
   */
  constructor(maxSize: number) {
    if (Number.isNaN(maxSize) || maxSize < 0) {
      throw new RangeError(`LruCache maxSize must be a number >= 0 (or Infinity), received ${maxSize}`)
    }
    this.maxSize = Math.floor(maxSize)
  }

  get size(): number {
    return this.entries.size
  }

  get(key: string): string | undefined {
    const value = this.entries.get(key)
    if (value !== undefined && this.isBounded()) {
      this.markAsMostRecentlyUsed(key, value)
    }
    return value
  }

  set(key: string, value: string): void {
    if (this.isDisabled()) return

    this.markAsMostRecentlyUsed(key, value)
    if (this.isOverCapacity()) {
      this.evictLeastRecentlyUsed()
    }
  }

  private isDisabled(): boolean {
    return this.maxSize === 0
  }

  private isBounded(): boolean {
    return this.maxSize !== Infinity
  }

  private isOverCapacity(): boolean {
    return this.entries.size > this.maxSize
  }

  private markAsMostRecentlyUsed(key: string, value: string): void {
    this.entries.delete(key)
    this.entries.set(key, value)
  }

  private evictLeastRecentlyUsed(): void {
    const [leastRecentlyUsedKey] = this.entries.keys()
    if (leastRecentlyUsedKey !== undefined) {
      this.entries.delete(leastRecentlyUsedKey)
    }
  }
}
