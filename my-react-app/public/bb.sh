#!/bin/bash

# check if C++ compiler is installed
if ! command -v g++ >/dev/null 2>&1 || ! g++ --version | grep -q "g++ (.*[.][0-9][0-9]"; then
  echo "C++ compiler not found. Installing..."
  sudo apt-get update
  sudo apt-get install g++
fi

# Check if Asio development headers are installed and have minimum version
ASIO_VERSION="1.10.9"
ASIO_INSTALLED_VERSION=$(dpkg -s libasio-dev 2>/dev/null | grep '^Version:' | awk '{print $2}')
if [ -z "$ASIO_INSTALLED_VERSION" ] || dpkg --compare-versions "$ASIO_INSTALLED_VERSION" "lt" "$ASIO_VERSION"; then
  echo "Asio development headers not found or version is too low. Installing..."
  sudo apt-get update
  sudo apt-get install libasio-dev
fi

# check if libxml is installed
if ! dpkg -s libxml2-dev >/dev/null 2>&1; then
  echo "libxml not found. Installing..."
  sudo apt-get update
  sudo apt-get install libxml2-dev
fi

# check if cppcnn is installed
if ! dpkg -s libmysqlcppconn-dev >/dev/null 2>&1; then
  echo "cppcnn not found. Installing..."
  sudo apt-get update
  sudo sudo apt-get install libmysqlcppconn-dev
fi
# Check if MySQL client library is installed
if ! dpkg -s libmysqlclient-dev >/dev/null 2>&1; then
  echo "MySQL client development library (libmysqlclient-dev) not found. Installing..."
  sudo apt-get update
  sudo apt-get install -y libmysqlclient-dev
fi

# check if jsoncpp is installed
if ! dpkg -s libjsoncpp-dev >/dev/null 2>&1; then
  echo "jsoncpp not found. Installing..."
  sudo apt-get update
  sudo apt-get install libjsoncpp-dev
fi

# Check if OpenSSL is installed
if ! command -v openssl >/dev/null 2>&1; then
  echo "OpenSSL not found. Installing..."
#   sudo apt-get install -y openssl
fi

# Check for rapidxml
if [ ! -f "/usr/local/include/rapidxml.hpp" ]; then
  echo "Installing rapidxml..."
  wget https://downloads.sourceforge.net/project/rapidxml/rapidxml/rapidxml%201.13/rapidxml-1.13.zip
  unzip rapidxml-1.13.zip
  sudo cp -r rapidxml-1.13/*.hpp /usr/local/include
fi
echo "All requirements installed!"



#  nano /etc/ld.so.conf.d/eagle-scripts.conf
#add path to lib : exemple
# /usr/local/bin/eagle-scripts/CppMainAppPROD/lib/HCAapSDKCom             
# /usr/local/bin/eagle-scripts/CppMainAppPROD/lib
# ldconfig
# make
# make run
