### Breaking: no Debian 12 package for now

The reeflow SDK libraries need glibc 2.38, and Debian 12 has 2.36, so releases no longer have a Debian 12 `.deb`. Use the Ubuntu 24.04 package, or the `.tar.gz` archive on another system with glibc 2.38 or newer. The Docker image is now based on Ubuntu 24.04. Debian 12 comes back once the SDK is built for its glibc.
