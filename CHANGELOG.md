# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [4.1.17]

### S3

- pin io.netty dependecies version to 4.1.142 (#126)

## [4.1.16]

### Core

- bump com.google.guava:guava to 33.8.0-jre (#125)

### S3

- pin commons-codec to 1.23.0 (#125)

## [4.1.15]

### Core

- bump com.google.guava:guava to 33.7.2-jre and com.fasterxml.jackson:jackson-bom to 2.21.8 (#124)

## [4.1.14]

### Changed

#### Core

- bump com.fasterxml.jackson:jackson-bom to 2.21.7 (#123)

## [4.1.13]

### Changed

#### AWS S3

- bump software.amazon.awssdk:bom to 2.54.20 (#122)

## [4.1.12]

### Changed

#### Core

- bump com.fasterxml.jackson:jackson-bom to 2.21.6 (#121)

#### AWS S3

- bump software.amazon.awssdk:bom to 2.53.3 (#121)

## [4.1.11]

### Changed

- bump software.amazon.awssdk:bom to 2.49.5 (#118)


## [4.1.10]

### Changed

- Bump com.fasterxml.jackson:jackson-bom to 2.21.5 and ch.qos.logback:logback-core to 1.5.35 (#117)

## [4.1.9]

### Changed

- Bump com.fasterxml.jackson:jackson-bom to 2.21.4 (#116)

## [4.1.8]

### Added

- Allow configuration of max block blob size for Azure module (#114)

### Changed

- Bumped software.amazon.awssdk:bom to 2.46.6

## [4.1.7]

### Changed

- Bumped software.amazon.awssdk:bom to 2.44.7 and ch.qos.logback:logback-classic to 1.5.25 (#113)

## [4.1.6]

### Changed

- Bumped software.amazon.awssdk to 2.42.26 (#112) 

## [4.1.5]

### Changed

- Bumped software.amazon.awssdk to 2.40.17 (#111)

## [4.1.4]

### Added

- S3 CircleCI job to run tests for esop-s3 (#109)
- Changelog to track changes between releases (#110)

### Security

- INS-40014 - io.netty:netty-handler for esop-s3 was bumped to 4.1.129.Final in order to address vulnerability CVE-2025-67735 (#107)
- INS-40333 [cassandra-image] Bump jackson.core version from 2.19.2 to 2.21.1 for esop to address vulnerability GHSA-72hv-8253-57qq (#108)

