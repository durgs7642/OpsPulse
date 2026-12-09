export type RandomSource = () => number;
export type IdGenerator = () => string;

export function createSeededRandom(seed: string): RandomSource {
  if (!seed.trim()) {
    throw new Error('A non-empty seed is required.');
  }

  let state = 0x811c9dc5;
  for (const character of seed) {
    state = Math.imul(state ^ character.charCodeAt(0), 0x01000193);
  }

  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
  };
}

export function createSeededUuidGenerator(random: RandomSource): IdGenerator {
  return () => {
    const bytes = Array.from({ length: 16 }, () => {
      const value = random();
      if (!Number.isFinite(value) || value < 0 || value >= 1) {
        throw new RangeError(
          'Random source must return a finite value in [0, 1).',
        );
      }
      return Math.floor(value * 256);
    });

    bytes[6] = (bytes[6]! & 0x0f) | 0x40;
    bytes[8] = (bytes[8]! & 0x3f) | 0x80;
    const hex = bytes
      .map((byte) => byte.toString(16).padStart(2, '0'))
      .join('');

    return [
      hex.slice(0, 8),
      hex.slice(8, 12),
      hex.slice(12, 16),
      hex.slice(16, 20),
      hex.slice(20),
    ].join('-');
  };
}
