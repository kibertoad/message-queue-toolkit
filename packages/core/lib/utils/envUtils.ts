let env: NodeJS.ProcessEnv = { ...process.env }

export function reloadConfig() {
  env = { ...process.env }
}

export function isProduction(): boolean {
  return env.NODE_ENV === 'production'
}
