# RPMs for the ISP log platform on Rocky Linux 9 (Step 1.12b). Built by scripts/e2e_rpm.py (`make rpm`) from the
# static musl binaries of `make build-static`, which are the binaries every test ran. Nothing here starts a
# service: Ansible starts them in order (Step 1.12c).
#
#   --define "src_root DIR"      the repository (read only)
#   --define "bin_root DIR"      the static binaries
#   --define "pkg_version X.Y.Z" the binaries' version

%global debug_package %{nil}
# Ship the binaries exactly as tested: no stripping, no rewriting.
%global __os_install_post %{nil}
%global prefix_dir /opt/isp-log-platform
%global conf_dir %{_sysconfdir}/isp-log-platform

Name:           isp-log-platform
Version:        %{pkg_version}
Release:        1%{?dist}
Summary:        ISP log management and CGNAT search platform
License:        LicenseRef-Proprietary
ExclusiveArch:  x86_64
BuildRequires:  systemd-rpm-macros

%description
The ISP log platform: the rsyslog forward receiver, the ingest worker, the segment writer, the quarantine store,
the monitor and the operator command-line tools.

# --- common ---------------------------------------------------------------------------------------------------
%package common
Summary:        Accounts, directories, SELinux and firewall files for the ISP log platform
Requires(pre):  shadow-utils
Requires:       policycoreutils-python-utils

%description common
The service accounts (isp-forward, isp-worker, isp-writer, isp-monitor, all in the group isp-platform), the
platform's directories, the SELinux modules and their install and remove scripts, the internal-port check,
status.sh, the rsyslog forward files, example configs and the runbooks. Real configs and secrets are never
shipped. Uninstalling keeps the accounts, the configs, the secrets, the logs and all data.

%pre common
getent group isp-platform >/dev/null || groupadd -r isp-platform
for account in isp-forward isp-worker isp-writer isp-monitor; do
    if getent passwd "$account" >/dev/null; then
        usermod -a -G isp-platform "$account"
    else
        useradd -r -U -G isp-platform -d / -s /sbin/nologin -c "ISP log platform ($account)" "$account"
    fi
done
exit 0

# --- services ---------------------------------------------------------------------------------------------------
%package -n isp-forward
Summary:        rsyslog forward receiver for the ISP log platform (ADR 0020)
Requires:       %{name}-common = %{version}-%{release}
%{?systemd_requires}

%description -n isp-forward
Receives the forwarded copy of each rsyslog line on 127.0.0.1:5514 and writes it to Kafka.

%package -n isp-ingest-worker
Summary:        Ingest worker for the ISP log platform (ADR 0021)
Requires:       %{name}-common = %{version}-%{release}
%{?systemd_requires}

%description -n isp-ingest-worker
Parses raw.syslog into canonical events and quarantine records, exactly once.

%package -n isp-segment-writer
Summary:        Segment writer and durable quarantine store for the ISP log platform (ADR 0021, ADR 0023)
Requires:       %{name}-common = %{version}-%{release}
%{?systemd_requires}

%description -n isp-segment-writer
Writes catalogued Parquet segments (isp-segment-writer@N) and keeps quarantine records durably
(isp-quarantine-store). Also reconciles the pipeline and replays quarantine records.

%package -n isp-monitor
Summary:        Monitor and alerting for the ISP log platform (ADR 0022)
Requires:       %{name}-common = %{version}-%{release}
%{?systemd_requires}

%description -n isp-monitor
Collects every service's metrics, evaluates the alert rules and sends email through a local relay.

%package cli
Summary:        Operator command-line tools for the ISP log platform
Requires:       %{name}-common = %{version}-%{release}

%description cli
isp-catalog, isp-kafka, isp-inventory, isp-replay, isp-parse and isp-segment.

# --- build ----------------------------------------------------------------------------------------------------
%prep
%build

%install
install -d %{buildroot}%{prefix_dir}/bin %{buildroot}%{_unitdir}
for binary in isp-forward isp-ingest-worker isp-segment-writer isp-monitor \
              isp-catalog isp-kafka isp-inventory isp-replay isp-parse isp-segment; do
    install -m 0755 %{bin_root}/$binary %{buildroot}%{prefix_dir}/bin/$binary
done
install -m 0755 %{src_root}/deploy/status.sh %{buildroot}%{prefix_dir}/bin/status.sh
for unit in isp-forward.service isp-ingest-worker.service isp-segment-writer@.service \
            isp-quarantine-store.service isp-monitor.service; do
    install -m 0644 %{src_root}/deploy/systemd/$unit %{buildroot}%{_unitdir}/$unit
done
install -d %{buildroot}%{prefix_dir}/share/selinux %{buildroot}%{prefix_dir}/share/firewall \
           %{buildroot}%{prefix_dir}/share/rsyslog %{buildroot}%{prefix_dir}/share/examples/schema \
           %{buildroot}%{prefix_dir}/docs/runbooks
install -m 0644 %{src_root}/deploy/selinux/*.te %{src_root}/deploy/selinux/*.fc %{buildroot}%{prefix_dir}/share/selinux/
install -m 0755 %{src_root}/deploy/selinux/*.sh %{buildroot}%{prefix_dir}/share/selinux/
install -m 0755 %{src_root}/deploy/firewall/check-internal-ports.sh %{buildroot}%{prefix_dir}/share/firewall/
install -m 0644 %{src_root}/deploy/firewall/isp-forward-5514.nft %{buildroot}%{prefix_dir}/share/firewall/
install -m 0644 %{src_root}/deploy/rsyslog/90-forward-isp-platform.conf %{src_root}/deploy/rsyslog/isp-forward.logrotate \
                %{buildroot}%{prefix_dir}/share/rsyslog/
install -m 0755 %{src_root}/deploy/rsyslog/*.sh %{buildroot}%{prefix_dir}/share/rsyslog/
install -m 0644 %{src_root}/configs/*.example.yaml %{buildroot}%{prefix_dir}/share/examples/
install -m 0644 %{src_root}/configs/schema/*.json %{buildroot}%{prefix_dir}/share/examples/schema/
install -m 0644 %{src_root}/docs/runbooks/*.md %{buildroot}%{prefix_dir}/docs/runbooks/
install -d -m 0750 %{buildroot}%{conf_dir}/secrets %{buildroot}%{_localstatedir}/log/isp-forward
# Installing never enables a service, whatever the host's preset policy: Ansible enables and starts them in order.
install -d %{buildroot}%{_presetdir}
cat > %{buildroot}%{_presetdir}/90-isp-log-platform.preset <<'PRESET'
# ISP log platform: enabled and started in order by Ansible (Step 1.12c), never by installing a package.
disable isp-forward.service
disable isp-ingest-worker.service
disable isp-segment-writer@.service
disable isp-quarantine-store.service
disable isp-monitor.service
PRESET

# --- scriptlets: enable and start are Ansible's job; removal stops and disables -----------------------------
%post -n isp-forward
%systemd_post isp-forward.service
%preun -n isp-forward
%systemd_preun isp-forward.service
%postun -n isp-forward
%systemd_postun isp-forward.service

%post -n isp-ingest-worker
%systemd_post isp-ingest-worker.service
%preun -n isp-ingest-worker
%systemd_preun isp-ingest-worker.service
%postun -n isp-ingest-worker
%systemd_postun isp-ingest-worker.service

%post -n isp-segment-writer
%systemd_post isp-quarantine-store.service
%preun -n isp-segment-writer
%systemd_preun isp-quarantine-store.service
if [ "$1" -eq 0 ] && command -v systemctl >/dev/null; then
    systemctl --no-reload disable --now 'isp-segment-writer@*.service' >/dev/null 2>&1 || :
fi
%postun -n isp-segment-writer
%systemd_postun isp-quarantine-store.service

%post -n isp-monitor
%systemd_post isp-monitor.service
%preun -n isp-monitor
%systemd_preun isp-monitor.service
%postun -n isp-monitor
%systemd_postun isp-monitor.service

# --- files ----------------------------------------------------------------------------------------------------
%files common
%dir %attr(0755,root,root) %{prefix_dir}
%dir %attr(0755,root,root) %{prefix_dir}/bin
%{prefix_dir}/bin/status.sh
%{prefix_dir}/share
%{prefix_dir}/docs
%dir %attr(0750,root,isp-platform) %{conf_dir}
%dir %attr(0750,root,isp-platform) %{conf_dir}/secrets
%dir %attr(0750,root,root) %{_localstatedir}/log/isp-forward
%{_presetdir}/90-isp-log-platform.preset

%files -n isp-forward
%{prefix_dir}/bin/isp-forward
%{_unitdir}/isp-forward.service

%files -n isp-ingest-worker
%{prefix_dir}/bin/isp-ingest-worker
%{_unitdir}/isp-ingest-worker.service

%files -n isp-segment-writer
%{prefix_dir}/bin/isp-segment-writer
%{_unitdir}/isp-segment-writer@.service
%{_unitdir}/isp-quarantine-store.service

%files -n isp-monitor
%{prefix_dir}/bin/isp-monitor
%{_unitdir}/isp-monitor.service

%files cli
%{prefix_dir}/bin/isp-catalog
%{prefix_dir}/bin/isp-kafka
%{prefix_dir}/bin/isp-inventory
%{prefix_dir}/bin/isp-replay
%{prefix_dir}/bin/isp-parse
%{prefix_dir}/bin/isp-segment

%changelog
* Sun Nov 29 2026 ISP log platform <noreply@example.invalid> - 0.1.0-1
- First packaging for the Rocky 9 pilot (Step 1.12b).
