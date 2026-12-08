PIPELINES=/home/admini/Documents/01-active-projects/project-sera/pipeline-orchestrator/pipelines

mkdir -p $PIPELINES/logs                       # create it yourself, see below
chgrp -R admini $PIPELINES                     # probably already true: it's your primary group
find $PIPELINES -type d -exec chmod 2775 {} +  # setgid + group-writable on every directory
setfacl -R -m g:admini:rwx $PIPELINES          # existing contents
setfacl -R -d -m g:admini:rwx $PIPELINES       # default ACL on every directory, so new items inherit
