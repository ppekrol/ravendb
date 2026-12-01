#!/bin/bash
# Best effort: share a folder over SMB from this runner and mount it, so the probe can test an SMB volume.
# The user and password exist only on this throwaway CI machine.
set -x
USER_NAME=palsmb
PASS='Pal-Smb-Probe-2026'
SHARE_DIR=/Users/Shared/palsmb

sudo sysadminctl -addUser "$USER_NAME" -password "$PASS"
sudo mkdir -p "$SHARE_DIR" && sudo chmod 777 "$SHARE_DIR"
# SMB needs the NT hash of the password: enable it, then set the password again so it is stored
sudo pwpolicy -u "$USER_NAME" -sethashtypes SMB-NT on || true
sudo dscl . -passwd "/Users/$USER_NAME" "$PASS"
sudo sharing -a "$SHARE_DIR" -S palsmb -s 001 || sudo sharing -a "$SHARE_DIR" -S palsmb
sudo defaults write /Library/Preferences/SystemConfiguration/com.apple.smb.server EnabledServices -array disk
sudo launchctl enable system/com.apple.smbd || true
sudo launchctl kickstart -k system/com.apple.smbd || sudo launchctl load -w /System/Library/LaunchDaemons/com.apple.smbd.plist || true
sleep 3
sharing -l | head -30
mkdir -p /tmp/smbmnt
for i in 1 2 3 4 5; do
  mount_smbfs "//$USER_NAME:$PASS@localhost/palsmb" /tmp/smbmnt && break
  sleep 3
done
mount | grep smbfs && echo "SMB_DIR=/tmp/smbmnt" >> "$GITHUB_ENV"
