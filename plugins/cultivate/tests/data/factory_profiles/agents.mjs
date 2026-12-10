// Inventory and model-resolution excerpts from opencode2-feature-factory@0.15.0:
// https://unpkg.com/opencode2-feature-factory@0.15.0/plugin/agents.js
//
// MIT License
// Copyright (c) 2026 opencode-feature-factory contributors
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

export const SPECIALISTS = Object.freeze([
  "story-writer", "codebase-researcher", "design-interpreter", "spec-writer",
  "work-decomposer", "work-reviewer", "test-verifier", "implementation-validator",
  "backend-builder", "frontend-builder",
]);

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
  // With no variant to apply, an agent on the host default stays unpinned so it follows the default.
  return existing?.model || profile?.model ? ref : undefined;
}
