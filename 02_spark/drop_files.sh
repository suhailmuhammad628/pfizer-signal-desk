#!/bin/bash
# drop_files.sh
# Simulates new FAERS files arriving: copies bronze files from 2025 Q4 into the
# streaming landing folder, one every 60 seconds.
#   bash drop_files.sh 1 2    copies the 1st and 2nd file of the quarter
#   bash drop_files.sh 3 5    copies the 3rd to 5th file

SRC=s3://isom671-faers-suhail/bronze/faers/year=2025/quarter=Q4/
DST=s3://isom671-faers-suhail/streaming/landing/

for f in $(aws s3 ls $SRC | awk '{print $4}' | sed -n "$1,$2p"); do
    aws s3 cp $SRC$f $DST$f --only-show-errors
    echo "[INFO] $(date +%H:%M:%S) dropped $f"
    sleep 60
done
