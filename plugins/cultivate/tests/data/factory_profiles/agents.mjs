// Resolution-only fixture from opencode2-feature-factory@0.14.3/plugin/agents.js
// (MIT, https://unpkg.com/opencode2-feature-factory@0.14.3/plugin/agents.js).
// Keep these functions in sync with the pinned adapter, not a local installation.
function usable(profile) {
  if (!profile || typeof profile !== "object") return null;
  return profile.model || profile.variant ? profile : null;
}

export function profileFor(name, role, { profiles = {}, profile } = {}) {
  return usable(profiles[name]) ?? usable(role ? profiles[role] : null)
    ?? usable(profiles.default) ?? usable(profile);
}

export function modelRef(model, variant) {
  if (typeof model !== "string") return undefined;
  const slash = model.indexOf("/");
  if (slash <= 0 || slash === model.length - 1) return undefined;
  return { providerID: model.slice(0, slash), id: model.slice(slash + 1), ...(variant ? { variant } : {}) };
}

export function resolvedModel({ existing, profile, effort, models = [], defaultModel }) {
  const base = existing?.model ?? modelRef(profile?.model) ?? (defaultModel?.providerID && defaultModel?.id
    ? { providerID: defaultModel.providerID, id: defaultModel.id } : undefined);
  if (!base) return undefined;
  const variant = existing?.model?.variant ?? profile?.variant ?? effort;
  const info = models.find((model) => model.providerID === base.providerID && model.id === base.id);
  const offered = !info || !Array.isArray(info.variants) || info.variants.some((entry) => entry?.id === variant);
  const { variant: _ignored, ...ref } = base;
  if (variant && offered) return { ...ref, variant };
  return existing?.model || profile?.model ? ref : undefined;
}
