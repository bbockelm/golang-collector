#!/bin/bash
# The central manager's pre-exec.sh, run by the htcondor/cm image before HTCondor starts: the volume for the
# negotiator's accounting (the spool volume) belongs to root when it is new.
chown condor:condor /var/lib/condor/spool
