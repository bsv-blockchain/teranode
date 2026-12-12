<div align="center">

<br/>

<a href="https://bsv-blockchain.github.io/teranode/"><img src="docs/assets/favicon.png" alt="BSV Blockchain" width="160" height="160"></a>

# Teranode

**Horizontally scalable node software for the BSV Blockchain.**

Welcome to the Teranode repository.<br/>
Get started with the Docker-based setup, the documentation, or the contributing guide.

<br/>

<a href="https://github.com/bsv-blockchain/teranode/releases"><img src="https://img.shields.io/github/v/release/bsv-blockchain/teranode?style=flat-square&logo=github&color=black" alt="Release"></a>
<a href="go.mod"><img src="https://img.shields.io/github/go-mod/go-version/bsv-blockchain/teranode?style=flat-square&logo=go&color=00ADD8" alt="Go Version"></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Open%20BSV%20License%20v6-blue?style=flat-square" alt="License"></a>

<br/>

<table align="center" border="0">
  <tr>
    <td align="right">
       <code>CI / CD</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/bsv-blockchain/teranode/actions/workflows/teranode_main_build.yaml"><img src="https://img.shields.io/github/actions/workflow/status/bsv-blockchain/teranode/teranode_main_build.yaml?branch=main&label=build&logo=github&style=flat-square" alt="Build"></a>
       <a href="https://github.com/bsv-blockchain/teranode/actions/workflows/docs-deploy.yml"><img src="https://img.shields.io/github/actions/workflow/status/bsv-blockchain/teranode/docs-deploy.yml?branch=main&label=docs&logo=github&style=flat-square" alt="Docs"></a>
       <a href="https://github.com/bsv-blockchain/teranode/commits/main"><img src="https://img.shields.io/github/last-commit/bsv-blockchain/teranode?style=flat-square&logo=git&logoColor=white&label=last%20update" alt="Last Commit"></a>
    </td>
    <td align="right">
       &nbsp;&nbsp;&nbsp;&nbsp; <code>Quality</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/bsv-blockchain/teranode/actions/workflows/nightly_tests.yaml"><img src="https://img.shields.io/github/actions/workflow/status/bsv-blockchain/teranode/nightly_tests.yaml?branch=main&label=nightly&logo=github&style=flat-square" alt="Nightly"></a>
       <a href="https://github.com/bsv-blockchain/teranode/actions/workflows/fuzz.yaml"><img src="https://img.shields.io/github/actions/workflow/status/bsv-blockchain/teranode/fuzz.yaml?branch=main&label=fuzz&logo=github&style=flat-square" alt="Fuzz"></a>
    </td>
  </tr>

  <tr>
    <td align="right">
       <code>Security</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/bsv-blockchain/teranode/actions/workflows/dependency-review.yml"><img src="https://img.shields.io/github/actions/workflow/status/bsv-blockchain/teranode/dependency-review.yml?event=pull_request&label=dependencies&logo=github&style=flat-square" alt="Dependencies"></a>
    </td>
    <td align="right">
       &nbsp;&nbsp;&nbsp;&nbsp; <code>Community</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/bsv-blockchain/teranode/graphs/contributors"><img src="https://img.shields.io/github/contributors/bsv-blockchain/teranode?style=flat-square&color=orange" alt="Contributors"></a>
       <a href="https://github.com/bsv-blockchain/teranode/discussions"><img src="https://img.shields.io/github/discussions/bsv-blockchain/teranode?style=flat-square" alt="Discussions"></a>
    </td>
  </tr>
</table>

</div>

<br/>
<br/>

<div align="center">

<h3><code>Project Navigation</code></h3>

</div>

<table align="center">
  <tr>
    <td align="center" width="33%">
       🚀&nbsp;<a href="#-installation"><code>Installation</code></a>
    </td>
    <td align="center" width="33%">
       📚&nbsp;<a href="#-documentation"><code>Documentation</code></a>
    </td>
    <td align="center" width="33%">
       🧭&nbsp;<a href="#-how-it-works"><code>How&nbsp;It&nbsp;Works</code></a>
    </td>
  </tr>
  <tr>
    <td align="center">
       🧰&nbsp;<a href="#-development"><code>Development</code></a>
    </td>
    <td align="center">
       🧪&nbsp;<a href="#-examples--tests"><code>Examples&nbsp;&&nbsp;Tests</code></a>
    </td>
    <td align="center">
       🔐&nbsp;<a href="#-security"><code>Security</code></a>
    </td>
  </tr>
  <tr>
    <td align="center">
       🤝&nbsp;<a href="#-contributing"><code>Contributing</code></a>
    </td>
    <td align="center">
       👥&nbsp;<a href="#-maintainers"><code>Maintainers</code></a>
    </td>
    <td align="center">
       📝&nbsp;<a href="#-license"><code>License</code></a>
    </td>
  </tr>
</table>

<br/>
<br/>

**Teranode is horizontally scalable node software for the BSV Blockchain.** It is for anyone getting started with the node, and for contributors to this repository. The easiest way to get started is [teranode-quickstart](https://github.com/bsv-blockchain/teranode-quickstart), the Docker-based setup for mainnet, testnet, teratestnet, and regtest. The full documentation is published at [bsv-blockchain.github.io/teranode](https://bsv-blockchain.github.io/teranode/), and you can browse the [documentation source](docs/index.md) in this repository.

<br/>
<br/>

## 🚀 Installation

The easiest way to get started with Teranode is to use [teranode-quickstart](https://github.com/bsv-blockchain/teranode-quickstart), the Docker-based setup for mainnet, testnet, teratestnet, and regtest.

The same path is the supported Docker installation in the [Docker installation guide](docs/howto/miners/docker/minersHowToInstallation.md). Further installation and operation guides are published with the [documentation](https://bsv-blockchain.github.io/teranode/).

<br/>

## 📚 Documentation

The full documentation is available at [bsv-blockchain.github.io/teranode](https://bsv-blockchain.github.io/teranode/), or you can browse the [documentation source](docs/index.md) directly in the repository.

| Document | Description |
| --- | --- |
| **[Documentation site](https://bsv-blockchain.github.io/teranode/)** | The full documentation. |
| **[Documentation source](docs/index.md)** | The same documentation in this repository. Start here to browse it. |
| **[Run a node](docs/howto/miners/docker/minersHowToInstallation.md)** | Docker or Kubernetes: install, configure, and operate a Teranode node as a miner or operator. |
| **[Develop](docs/howto/developerSetup.md)** | Local dev environment, contributing workflow, and task-oriented how-to guides. |
| **[What is Teranode?](docs/topics/teranodeIntro.md)** | Why Teranode exists, what problem it solves, and the design principles behind it. |
| **[Architecture](docs/topics/architecture/teranode-overall-system-design.md)** | Overall system design. |
| **[Microservices overview](docs/topics/architecture/teranode-microservices-overview.md)** | Propagation, Validator, Block Assembly, Block Validation, Blockchain: how they fit together. |
| **[Reference](docs/references/projectStructure.md)** | API specs, settings, glossary, error handling, protobuf, and more. |
| **[Configuration](docs/references/settings.md)** | Settings reference: global, policy, services, stores, Kafka, and per-service tuning. |
| **[Contribute](docs/howto/forkAndPullRequestGuidelines.md)** | Fork the repo, follow the PR process, and submit changes to Teranode. |

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/bsv-blockchain/teranode)

<br/>

## 🧭 How It Works

Teranode is horizontally scalable node software for the BSV Blockchain, built as a collection of microservices. The [introduction](docs/topics/teranodeIntro.md) explains why it exists and the design principles behind it. The [microservices overview](docs/topics/architecture/teranode-microservices-overview.md) and the [architecture overview](docs/topics/architecture/teranode-overall-system-design.md) describe how the services fit together.

<br/>

## 🧰 Development

Local setup, the contributing workflow, and task-oriented how-to guides are in the [developer setup](docs/howto/developerSetup.md) guide. The pull request workflow is summarized in the [contributing guide](CONTRIBUTING.md) and written out in the [fork and pull request guidelines](docs/howto/forkAndPullRequestGuidelines.md).

<br/>

## 🧪 Examples & Tests

The test suites live in [`test/`](test/README.md). [Running Tests](docs/howto/runningTests.md) documents how to run them, and the QA guide for functional requirement tests is [Functional Requirement Tests](docs/topics/functionalRequirementTests.md).

<br/>

## 🔐 Security

Pull requests are scanned for hard-coded secrets ([`.github/workflows/gitleaks.yaml`](.github/workflows/gitleaks.yaml)) and for dependency changes ([`.github/workflows/dependency-review.yml`](.github/workflows/dependency-review.yml)).

Operator guidance for deployments:

- [Docker security best practices](docs/howto/miners/docker/minersSecurityBestPractices.md)
- [Kubernetes security best practices](docs/howto/miners/kubernetes/minersSecurityBestPractices.md)

<br/>

## 🤝 Contributing

See the [contributing guide](./CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md).

To file a bug report, [open an issue](https://github.com/bsv-blockchain/teranode/issues/new?template=bug_report.md).

To ask a question or start a conversation, [create a new discussion](https://github.com/bsv-blockchain/teranode/discussions/new?category=q-a).

<br/>

## 👥 Maintainers

Maintainers review and merge contributions, manage releases, and make the final call when there is a dispute. The role, and how someone becomes a maintainer, is defined in [Project Governance](GOVERNANCE.md).

<br/>

## 📝 License

Teranode is licensed under the [Open BSV License](LICENSE) Version 6, granted by the BSV Association. The license allows use of this software exclusively on the BSV Blockchain. The full terms are in [LICENSE](LICENSE).

[![License](https://img.shields.io/badge/license-Open%20BSV%20License%20v6-blue?style=flat)](LICENSE)
