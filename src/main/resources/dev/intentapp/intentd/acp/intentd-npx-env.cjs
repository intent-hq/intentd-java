'use strict';
(() => {
  const env = process.env;
  const preload = env.INTENTD_NPX_ENV_PRELOAD;
  if (!preload) return;
  delete env.INTENTD_NPX_ENV_PRELOAD;
  const withoutPreload = (vars) => {
    const options = vars.NODE_OPTIONS || '';
    const at = options.lastIndexOf(preload);
    if (at < 0) return;
    const rest = (options.slice(0, at) + options.slice(at + preload.length)).trim();
    if (rest) vars.NODE_OPTIONS = rest;
    else delete vars.NODE_OPTIONS;
  };
  withoutPreload(env);
  const isNpmVar = (key) =>
    key.slice(0, 4).toLowerCase() === 'npm_' || key === 'INIT_CWD' || key === 'NODE';
  const launched = Object.entries(env).filter(([key]) => isNpmVar(key));
  const fs = require('fs');
  const path = require('path');
  const launchedPath = process.platform === 'win32' ? undefined : env.PATH;
  const ancestors = new Set();
  for (let dir = process.cwd(), up; dir !== up; up = dir, dir = path.dirname(dir)) {
    ancestors.add(path.join(dir, 'node_modules', '.bin'));
  }
  const isExecutable = (file) => {
    try {
      fs.accessSync(file, fs.constants.X_OK);
      return fs.statSync(file).isFile();
    } catch {
      return false;
    }
  };
  const restorePath = (vars, cmd, args) => {
    if (launchedPath === undefined || !Array.isArray(args) || args.length !== 2 || args[0] !== '-c') return args;
    const script = args[1];
    const name = typeof cmd === 'string' && /^(?:'([\w@.+-]+)'|([\w@.+-]+))$/.exec(cmd);
    if (!name || (script !== cmd && !script.startsWith(cmd + ' '))) return args;
    const bin = name[1] || name[2];
    const dirs = (vars.PATH || '').split(path.delimiter);
    const found = dirs.filter((dir) => path.isAbsolute(dir)).map((dir) => path.join(dir, bin)).find(isExecutable);
    if (!found) return args;
    const launchedDirs = new Set(launchedPath.split(path.delimiter));
    const packageBins = dirs.filter((dir) => path.isAbsolute(dir) && !launchedDirs.has(dir)
      && !ancestors.has(dir) && path.basename(dir) !== 'node-gyp-bin');
    vars.PATH = [launchedPath, ...packageBins].filter(Boolean).join(path.delimiter);
    return ['-c', `'${found.replace(/'/g, `'\\''`)}'` + script.slice(cmd.length)];
  };
  const childProcess = require('child_process');
  const spawn = childProcess.spawn;
  childProcess.spawn = function (file, args, options) {
    const withArgs = Array.isArray(args);
    const opts = (withArgs ? options : args) || {};
    const vars = opts.env;
    if (!vars || vars.npm_lifecycle_event !== 'npx') return spawn.apply(this, arguments);
    const clean = {};
    for (const [key, value] of Object.entries(vars)) if (!isNpmVar(key)) clean[key] = value;
    for (const [key, value] of launched) clean[key] = value;
    withoutPreload(clean);
    const next = { ...opts, env: clean };
    if (!withArgs) return spawn.call(this, file, next);
    return spawn.call(this, file, restorePath(clean, vars.npm_lifecycle_script, args), next);
  };
})();
