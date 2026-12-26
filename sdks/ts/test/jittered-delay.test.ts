import { jitteredDelay } from "../src/client/client";

/** Largest float64 strictly below 1: sampling this sits at the upper bound. */
const SAMPLE_JUST_BELOW_ONE = 1 - Number.EPSILON / 2;

/**
 * Deterministic PRNG (mulberry32) so the distribution test holds on a fixed
 * seed and can never flake.
 */
function seededRandom(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe("jitteredDelay", () => {
  test("r=0 collapses to zero delay", () => {
    expect(jitteredDelay(1000, 2, 0, 30000, 0)).toBe(0);
  });

  test("r→1⁻ approaches the upper bound", () => {
    expect(jitteredDelay(1000, 2, 0, 30000, SAMPLE_JUST_BELOW_ONE)).toBeCloseTo(1000, 6);
    expect(jitteredDelay(1000, 2, 5, 30000, SAMPLE_JUST_BELOW_ONE)).toBeCloseTo(30000, 6);
  });

  test("bound converges to max as attempts grows", () => {
    for (const attempts of [0, 1, 2, 3, 4, 5, 10, 30]) {
      const bound = Math.min(1000 * Math.pow(2, attempts), 30000);
      expect(jitteredDelay(1000, 2, attempts, 30000, SAMPLE_JUST_BELOW_ONE)).toBeCloseTo(bound, 6);
    }
    // From attempts ≥ 5 (1000 × 2⁵ = 32000 > 30000) the bound is pinned at max.
    expect(jitteredDelay(1000, 2, 5, 30000, SAMPLE_JUST_BELOW_ONE)).toBeLessThan(30000);
  });

  test("delay stays within the bound for arbitrary samples", () => {
    const rng = seededRandom(42);
    for (let i = 0; i < 500; i++) {
      const attempts = i % 20;
      const bound = Math.min(1000 * Math.pow(2, attempts), 30000);
      const delay = jitteredDelay(1000, 2, attempts, 30000, rng());
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThan(bound);
    }
  });

  test("degenerate inputs are defended", () => {
    // Zero or negative initial delay collapses to zero regardless of sample.
    expect(jitteredDelay(0, 2, 3, 30000, 0.7)).toBe(0);
    expect(jitteredDelay(-5, 2, 3, 30000, 0.7)).toBe(0);
    // A zero max caps every bound to zero.
    expect(jitteredDelay(1000, 2, 3, 0, 0.7)).toBe(0);
    // Negative attempts count as zero.
    expect(jitteredDelay(1000, 2, -7, 30000, 0.5)).toBe(500);
    // Out-of-range samples clamp into [0,1).
    expect(jitteredDelay(1000, 2, 0, 30000, -0.5)).toBe(0);
    expect(jitteredDelay(1000, 2, 0, 30000, NaN)).toBe(0);
    expect(jitteredDelay(1000, 2, 0, 30000, 2)).toBeCloseTo(1000, 6);
    expect(jitteredDelay(NaN, 2, 0, 30000, 0.5)).toBe(0);
  });

  test("distribution: mean of 2000 samples sits in [0.4, 0.6] × bound", () => {
    const rng = seededRandom(20261226);
    const bound = Math.min(1000 * Math.pow(2, 3), 30000); // 8000
    const samples = 2000;
    let total = 0;
    for (let i = 0; i < samples; i++) {
      total += jitteredDelay(1000, 2, 3, 30000, rng());
    }
    const mean = total / samples;
    expect(mean).toBeGreaterThanOrEqual(0.4 * bound);
    expect(mean).toBeLessThanOrEqual(0.6 * bound);
  });
});
