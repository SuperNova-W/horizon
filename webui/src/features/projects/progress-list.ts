/** False for a project that Horizon does not track against a SOW (pipeline/project_settings.yaml). */
export const hasProgressList = (health: { dimensions: { missingReason: string | null }[] }) =>
  !health.dimensions.some((dimension) => dimension.missingReason === 'no_progress_list')
