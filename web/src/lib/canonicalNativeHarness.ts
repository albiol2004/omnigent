const NATIVE_HARNESS_ALIASES: Record<string, string> = {
  "native-claude": "claude-native",
  "native-codex": "codex-native",
  "native-pi": "pi-native",
  "native-cursor": "cursor-native",
  "native-kiro": "kiro-native",
  "native-goose": "goose-native",
  "native-qwen": "qwen-native",
  "native-kimi": "kimi-native",
  "native-hermes": "hermes-native",
  "native-opencode": "opencode-native",
  agy: "antigravity-native",
  "native-antigravity": "antigravity-native",
  "agy-native": "antigravity-native",
  "native-agy": "antigravity-native",
};

export function canonicalNativeHarness(harness: string): string {
  return NATIVE_HARNESS_ALIASES[harness] ?? harness;
}

export function canonicalHarness(harness: string): string {
  return canonicalNativeHarness(harness === "google-antigravity" ? "antigravity" : harness);
}
