%global gomodulesmode GO111MODULE=auto
%define debug_package %{nil}

# pdfium.dll for printagent, from https://github.com/bblanchon/pdfium-binaries
%global pdfium_release 8125
%global pdfium_url https://github.com/bblanchon/pdfium-binaries/releases/download/chromium/%{pdfium_release}/pdfium-win-x64.tgz
%global pdfium_sha256 9a964261760cff52570aabf038ab346d3a5034dd8b30d0d5fe8861235d356b8b

Name:		printing3
Version:	0.0.1
Release:	1%{?dist}
Summary:	Windows PDF print agent for contests

License:	MIT and Apache-2.0 and BSD-3-Clause
URL:		https://github.com/contester/printing3
Source0:	%{name}-%{version}.tar.gz
Source1:	%{pdfium_url}

BuildRequires:	golang

%description
printagent is a Windows program shipped in %{_datadir}/%{name} together with
pdfium.dll. It connects to the contest web application over HTTP and SSE,
claims rendered PDF print jobs, and sends them to Windows printers.

%prep
%setup -q
# tito only copies the git tarball into SOURCES, so fetch pdfium ourselves
# if it isn't there (spectool -g and Copr provide it). The checksum below
# applies either way.
[ -f %{SOURCE1} ] || curl -fsSL -o %{SOURCE1} %{pdfium_url}
echo "%{pdfium_sha256}  %{SOURCE1}" | sha256sum -c -
mkdir pdfium
tar xzf %{SOURCE1} -C pdfium bin/pdfium.dll LICENSE

%build
GOOS=windows GOARCH=amd64 go build -o bin/printagent-amd64.exe ./printagent
# The HP LaserJet P1102 driver, which runs inside printagent, crashes on addresses above 4 GB; see tools/lowva.
go run ./tools/lowva bin/printagent-amd64.exe

%install
%{__install} -v -D -m 644 -t %{buildroot}%{_datadir}/%{name} bin/printagent-amd64.exe printagent.example.toml
%{__install} -v -D -m 644 -t %{buildroot}%{_datadir}/%{name} pdfium/bin/pdfium.dll
%{__install} -v -D -m 644 -T pdfium/LICENSE %{buildroot}%{_datadir}/%{name}/pdfium-LICENSE

%files
%dir %{_datadir}/%{name}
%{_datadir}/%{name}/*

%changelog
* Sun Nov 01 2026 Paul Komkoff <i@stingr.net> 0.0.1-1
- initial package: busyprint service and cross-built printagent for Windows
