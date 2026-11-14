/** Release gate, deliberately not an environment flag or browser preference.
 * Horizon is open to everyone (no sign-in). Turn this on once the API reads the
 * published Track 4/5 tables instead of its unavailable placeholder store.
 */
export const horizonIntegrations = Object.freeze({
  readApis: false,
})
