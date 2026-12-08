// Copy to the dedicated launcher directory on the system disk after review.
// Never execute pm2 save from this configuration or from application startup.
module.exports={apps:[{
  name:'musicbrainz-updater',
  script:'/usr/bin/node',
  args:['/opt/musicbrainz-updater-bootstrap/launcher.mjs'],
  cwd:'/opt/musicbrainz-updater-bootstrap',
  interpreter:'none', // Direct execution: do not wrap the ESM entry in PM2's container.
  exec_mode:'fork',instances:1,autorestart:true,stop_exit_codes:[0,78],
  kill_timeout:60000,exp_backoff_restart_delay:1000,
  out_file:'/var/log/musicbrainz-updater/stdout.log',
  error_file:'/var/log/musicbrainz-updater/stderr.log',merge_logs:true,time:true,
  env:{MB_UPDATER_BOOTSTRAP_CONFIG:'/private/musicbrainz-updater/bootstrap.json'}
}]};
