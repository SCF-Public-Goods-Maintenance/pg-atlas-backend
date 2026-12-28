# Changelog

## [0.10.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.9.0...v0.10.0) (2026-12-28)


### Features

* **API:** filter projects and repositories by forge owner ([#141](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/141)) ([e910e22](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/e910e22062aa1a3710f307bd73f7a91f5a5a74b7))
* **graph:** integrate GitHub dependents with SBOM coverage ([#142](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/142)) ([b769f3c](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/b769f3c60281d029890a1468a10da9b0e8d5c87a))


### Bug Fixes

* **metrics:** exclude maintainer-opened items from backlog count and median_open_days ([#133](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/133)) ([f10b352](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/f10b352fe46512d658d65b67f179f2656de1253f))

## [0.9.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.8.1...v0.9.0) (2026-12-03)


### Features

* **script:** allow draft script to read merged proposals ([#125](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/125)) ([aa4d4c8](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/aa4d4c8c777b5dbe04754dd0a359e42cfa5f62bd))
* **script:** draft declared maintainers from Stroopies and PG proposals ([#127](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/127)) ([99eaa67](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/99eaa67bc2ab8ef1157475fa412f0e70632cd497))
* use project maintainers in maintenance profiles (PG-D4) ([#132](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/132)) ([d26d366](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/d26d366d2cf32833f5368a0aedbd1f1008767cfc))


### Bug Fixes

* **API:** extend project metadata response model ([#131](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/131)) ([7104b32](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/7104b324193265f23ec0acd388011b7751bc2368))
* **crawlers:** keep Packagist branches out of release lists ([#129](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/129)) ([895f74f](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/895f74fab99fb3119f32d6b79c582d4e6e0add1a))

## [0.8.1](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.8.0...v0.8.1) (2026-11-23)


### Bug Fixes

* **API:** declare additional http responses ([#117](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/117)) ([f1fd143](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/f1fd143f10270f3da5c369094eb5b72a978ae7b8))
* **ci:** avoid parsing the Release Please pull request object in the commit step ([#123](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/123)) ([e351222](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/e35122273478e94c248d07bc881fd0d208dd2857))
* **CI:** update uv.lock in release pull requests ([#120](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/120)) ([7ab6d6e](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/7ab6d6e694cd0c399cc3795625a800500fb9e413)), closes [#51](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/51)

## [0.8.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.7.0...v0.8.0) (2026-11-19)


### Features

* **bootstrap:** demote github forks into redirect vertices ([#99](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/99)) ([eee2804](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/eee2804e683ffcfc1c92d0f6f5786a00905454c9)), closes [#93](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/93)
* **metrics:** add gated maintenance signal collection and profiles ([#85](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/85)) ([cfbed74](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/cfbed74edb7407a34cc0aa900cefb0933d671f87))
* **sbom:** reprocess existing submissions by ID ([#116](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/116)) ([890d10d](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/890d10d930d1b3ce9b4f456f56b32c9a96298ae9))


### Bug Fixes

* **API:** accept project ids that contain a slash ([#112](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/112)) ([add51df](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/add51df5e12b98aaaa4f5cac8b8e00f9caa9d60e))
* **bootstrap:** absorb SBOM package vertices under their purl spelling ([#84](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/84)) ([052fc80](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/052fc805f7b17360835f56066a17b739ebbcbc8a))
* **bootstrap:** clear stale repo-project associations ([#92](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/92)) ([15e6272](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/15e6272f5ed9a44f58df51d290df5061766456db))
* enforce lowercase RepoVertex identity ([#109](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/109)) ([a996307](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a99630765f4bcf6125bff0b39c70ff9db56f0a42))
* **gitlog:** preserve audit history when repos are demoted ([#101](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/101)) ([98e05b2](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/98e05b28b9937397f8d534f2090689984d5edf89))
* resolve GitHub-hosted Go root module dependencies ([#110](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/110)) ([c91e5cf](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/c91e5cff3f161de5863448f94ba4ae08413d351d))
* **SBOM:** resolve release-purls during `ExternalRepo` upserts ([#87](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/87)) ([de84b7b](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/de84b7b715991727a5b408392744319d5bfe3292))


### Performance Improvements

* **db:** reduce deadlocks during update transactions ([#81](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/81)) ([75eb73d](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/75eb73d1f47d30b2fa630e0ed2855eb1838f8423))


### Dependencies

* upgrade to latest; migrate to httpx2 ([#104](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/104)) ([05be8a9](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/05be8a9e8ad4812002df8342eabb2bc085d75183))

## [0.7.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.6.0...v0.7.0) (2026-09-11)


### Features

* **bootstrap:** new option to process only selected projects ([ddd92bf](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/ddd92bf25919dc833479bdf552f06b6069d2129a))
* **crawlers:** add GitHub dependents observation crawler ([#76](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/76)) ([e09be51](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/e09be51869082850d39e5f9bb44cc47eb6bd4d42))
* **crawlers:** add NPM, Cargo, and PyPI registry crawlers ([#66](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/66)) ([5b83c06](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/5b83c06e61aef4428ba4185d8ad93bf9e4e79c4f))
* **data:** allow Public Goods proposals to patch bootstrapped project info ([#73](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/73)) ([3067fb0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/3067fb08c04d36ff95342f5988ae3ca319350ef6))
* let project overrides insert or patch ([#72](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/72)) ([61df102](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/61df102e9615a8e3c7e756f72dc607700b4ad003))
* **script:** generate a row of shields.io metric badges for projects ([#75](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/75)) ([a93e380](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a93e3804a9aa26a878931876f5e3083e902c8382))


### Bug Fixes

* **bootstrap:** pass required vars for github dependents to the crawl job ([#77](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/77)) ([935de42](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/935de4256a531fe276c893060eb00660b21ab25a))
* **DB:** make all DB model enums JSON serializable ([d527338](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/d5273387a76155433f8c445036bebbe98c5c8485))
* **gitlog:** skip commits that have timestamps in the future ([#78](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/78)) ([aca7508](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/aca7508a1a9d57314528d16edc95085e3d14f5cc))


### Dependencies

* upgrade all to apply mitigations ([1aab947](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/1aab947feeccc353e1aa8735079fa3f8f0c16e49))
* upgrade all; generate deps.dev client stubs ([256e8f6](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/256e8f638c371ea9f3ce30e4c56e29ae54b2a879))


### Documentation

* add deepwiki and github badges to readme ([1e47af3](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/1e47af368f9d03eb60743aafc8eb66ee384f240c))

## [0.6.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.5.0...v0.6.0) (2026-04-21)


### Features

* **api:** add rate limiting and readiness health check ([#61](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/61)) ([34ff94f](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/34ff94fd862cd55f59b8a1153d92f7990e77476c))
* **API:** add server-side sorting, category filter, and round filter to Projects and Repos ([#49](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/49)) ([3d5a866](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/3d5a866719416e544fa078a933320c7f760397d3))
* **crawlers:** fetch and materialize download counts from package registries ([#62](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/62)) ([52a316f](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/52a316f27ecc1f0d22980c008767f3babd6b8048)), closes [#23](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/23)
* **gitlog:** schedule repo updates with a dormancy-based cadence ([#47](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/47)) ([3fd48d7](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/3fd48d7ba78c76dde7a15eaef2a7beecb4fd8dfa))
* **ingestion:** trigger criticality recompute from SBOM and bootstrap ([#56](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/56)) ([c2ee63a](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/c2ee63a7f6d5de658b077085d6228652b103f85e))
* **metrics:** materialize A9 repo/project criticality ([#50](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/50)) ([7ed7751](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/7ed77519cb674b4b4c284a1f21e1d8a249be1d0c))
* **metrics:** materialize pony factor from gitlog artifacts ([#57](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/57)) ([2df92b5](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/2df92b510685bca423369a4ff07bc6a64de8765d))
* **metrics:** materialize project adoption score ([#58](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/58)) ([9c437c4](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/9c437c4b09aaf66b993a3115530953e25e0c5603))


### Bug Fixes

* **gitlog:** add Filebase S3 credentials to worker step ([09f587a](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/09f587aef8bb16cc251c1ed55e760b61bf232e52))
* **procrastinate:** patch logging handlers in tee helper ([e36fe2e](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/e36fe2e408e7c84692b8506178e8e4b44ba285f5))
* **workers:** always materialize and summarize ([97fbd44](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/97fbd4488b08ac547d594879a6ebabc807941ec5))


### Performance Improvements

* **metrics:** do bulk updates, no ORM UoW, and keep data columnar ([e25aa7a](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/e25aa7a2c8392291ad60cc9072629b9e572b013e))
* **metrics:** reduce materialize criticality and pony row locks and WAL churn ([58052d7](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/58052d7beab864da39ce5f9bb54c8c8388f43037))

## [0.5.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.4.1...v0.5.0) (2026-04-12)


### Features

* **API:** add active contributors 30d + 90d to project and repo detail ([ec935de](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/ec935de3771f04c7e90038b7223665572ceb4ee1))
* **API:** add active repos 90d metric to metadata ([45938bc](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/45938bc4d6b72fa22ec15d6f11f939e8cab343dd))
* **gitlog:** integrate with procrastinate ([a6b1955](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a6b1955a4b0bbfacf63d3d3e40d15b9dff8339d1))
* **gitlog:** store raw output as .gitlog artifact ([3756cbc](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/3756cbc009cba51faa548fe92a31d2a359661272))
* **ingestion:** queue SBOM post-validation processing ([8da2177](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/8da2177138ee6d0591fc67baad822422b7baf673))
* restrict CORS to GET method with allow-all origins ([#29](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/29)) ([0c68236](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/0c68236fd680fa19bf9a99f3e81f61bb55b6dcbd))
* **SBOM:** process queue in dedicated workflow ([#32](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/32)) ([9330dc0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/9330dc037f1c47b61bceef157a0e8e9546e9451b))
* **SBOM:** reprocess targeted failed submissions ([#35](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/35)) ([1b67003](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/1b67003f6cbc882df72af28875b41de25ab7aae5))


### Bug Fixes

* **persistence:** untangle IPFS reads from Filebase S3 writes ([#39](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/39)) ([4a0da53](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/4a0da535d3a7692a729823df0e7fa17f6c891ed8))
* **SBOM:** semantically deduplicate SBOM artifacts before persistence ([#34](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/34)) ([16ca3cb](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/16ca3cb945dbdf96597c01c1a89a4609fee7dd3e))
* **storage:** persist SBOM artifacts in Filebase ([eefb4d3](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/eefb4d32519e5db5c36eb07cdd0c990d38cb5960))
* **storage:** put types_aiobotocore_s3 import behind TYPE_CHECKING guard ([#33](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/33)) ([8359952](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/835995273acce78353cdbf9e210f77012870dd8f))


### Performance Improvements

* explore treeless clone with auth [WIP] ([4ba2af1](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/4ba2af148560f450280978810ace5833119b9e1f))


### Dependencies

* upgrade to procrastinate&gt;=3.8.1 ([812fb91](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/812fb9175bb58e82e0c8fe6af0cf30170c7a187b))

## [0.4.1](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.4.0...v0.4.1) (2026-04-05)


### Documentation

* **SDK:** change references to repo and package name ([bb98d33](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/bb98d3344fb101ac59886894c0e3c0eda58eecba))

## [0.4.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.3.0...v0.4.0) (2026-04-04)


### Features

* **API:** add `project_id` field to `ProjectDetailResponse` ([9021637](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/90216370a816eebb999688c44d1b2458a57d01b4))
* **API:** create all API endpoints needed to unblock SDK and frontend development ([#22](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/22)) ([83df2ac](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/83df2acbc9048eb5ca917ae882fb7c9a65fb1f29))


### Documentation

* **API:** add contribute-data section and generate prettier route IDs ([24e7456](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/24e74569c0c67b8a92a679c8d9b67bfe5bec34b2))
* **migrations:** document single-db local workflow ([#21](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/21)) ([ba61dfa](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/ba61dfa85a8d95c12b5b9de990150c0a174f04bb))
* provide release instructions ([b7660e8](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/b7660e82e355f041c2d67d9c9f0541d5f6666230))

## [0.3.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.2.0...v0.3.0) (2026-04-02)


### Features

* **metrics:** graph builder, active subgraph, transitive criticality ([#11](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/11)) ([bf4c866](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/bf4c866444d5bae02d198acf9e4b28c166c84035))
* **metrics:** implement exact A6 active subgraph projection ([a46d953](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a46d953be293de24bdf7829a0c8a55d270417895))
* **metrics:** implement exact A6 active subgraph projection ([ca9c6e8](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/ca9c6e8ea914b1591a0bb5fb8771ae41a70c143f))


### Bug Fixes

* **QA:** migrate to OpenGrants schema v1.0.11 and harden the bootstrap pipeline ([#20](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/issues/20)) ([056a55e](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/056a55e1f9ff5dcfe181d10778b319d479ad4559))


### Performance Improvements

* **metrics:** use single-pass traversal for A6 projection ([8879b39](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/8879b390a4b443dff16366999d85470c5197f87a))

## [0.2.0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/compare/v0.1.0...v0.2.0) (2026-03-17)


### Features

* add git log parser and contributor statistics ([0294005](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/0294005616ba4dc0d4c0f3fbe6c222bd215aa7f9))
* add pub.dev and Packagist registry crawlers ([98a53f0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/98a53f0fc4dd16b89ece21cd49cc53b3b3a20ace))
* add pub.dev and Packagist registry crawlers ([2a96bf3](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/2a96bf35ec8491045401c1cc426d801f417d1682))
* **alembic:** switch to multiple bases with procrastinate init ([84e1db8](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/84e1db8b5746c40b5380211c2b1b39ac6beb7430))
* **db:** apply new revisions during container startup ([bae1000](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/bae1000a5b1267f15504315a2be8e02da4ca3af2))
* **db:** create the initial db schema ([88514f9](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/88514f930bd9200737ca19df1ac8c02e44f72e89))
* **db:** implement the two-level data model in sqlalchemy ([0f0b751](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/0f0b7511ff67467c3e50580ad832cf9c2a7e47e0))
* **db:** persist submitted sboms ([c7f618d](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/c7f618d16e8b23b908ebb733386cc2e794c311a2))
* **deps.dev:** generate gRPC client from proto ([a0e5673](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a0e5673fdca61c7b86e897aa8c47546b7baa82cf))
* **gitlog:** add git log parser with bot-aware contributor stats ([66bedb3](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/66bedb36fd1213a721c59019a9ff5d5ace851c90))
* **procrastinate:** recover stale queue state ([f1f5182](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/f1f51821bda30c6912f6e821f1807f37c7a1928a))
* **procrastinate:** setup and define bootstrap tasks and workers ([f330ea5](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/f330ea52b1a1e5b322eac839b1b76ac3d9677636))
* **procrastinate:** worker environment for the bootstrap tasks ([70123eb](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/70123eb03d72eff2ac5ac0c5fbeb5ad91cd9ac95))
* **SBOM:** add list and detail endpoints ([4b0d824](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/4b0d82457462274106126f004af046357c18ee69))
* **SBOM:** store raw submissions in filesystem for local dev ([9877a41](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/9877a41176a029e62a3013e641abd257b84e622f))


### Bug Fixes

* **ci:** align pre-commit ruff to v0.15.2; accept PEP 758 bracketless except ([99069bf](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/99069bfe4c0a9e5175816c30f3cc754e9f018cdf))
* **config:** strip any query params for sqlalchemy ([ac3bf11](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/ac3bf1130a95b48317c90ecdd18c1d0ec893be4c))
* **db:** deduplicate multiple pinned versions ([968f7bc](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/968f7bc580ccf53bc1a72c43454b0ffa6fe68174))
* **db:** remove the reserved pg_ prefix ([244a309](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/244a309880e8eeb04b85826e669e665dc37f6056))
* **deps.dev:** regenerate a native async client ([de8192c](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/de8192c45cc1ee80643acbe49b785d8b666dadb5))
* **deps.dev:** replace asyncio wrappers with per-call stub + channel ([67133ea](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/67133eaab308de84ea68d2067851df2be9a09b1f))
* **gitlog:** filter remaining bots and minor/style improvements ([4a9268b](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/4a9268bde151e1fb3ae6363ee36cfa9347165d98))
* print details for OIDC audience mismatch ([cf135f0](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/cf135f04a4cf0452b83cd633de02daac7b7483de))
* **procrastinate:** improve handoff from crawl_github_repo to crawl_package_deps: ([a3cfe84](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/a3cfe84d5ca810b53a6a08a36ee47b30c07b1e32))
* **test:** cannot assume env db url format; pubdev now gives download count ([76b91f9](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/76b91f9644f9ddad93804a3c7e951794baeeeff5))
* unwrap github sbom envelope ([626a118](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/626a118395398b282c178a282c5e2a40188c1b42))
* use last-30-day downloads for adoption_downloads per spec ([bdf98c1](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/bdf98c1d6280691aee3ce42bb151020cbb65f728))


### Dependencies

* **CI:** update used actions ([9934c42](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/9934c4216d1b812c9a48fc1b9572f90272df5614))
* **procrastinate:** add dependencies for the bootstrap pipeline ([bd57d3a](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/bd57d3a76339cd6f7eec79a8e6bbd0e31a26b441))


### Documentation

* show pre-commit.ci status ([7fdd54f](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/7fdd54f7f402e6984deef892f813beab5442300a))
* update instructions ([de9620f](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/de9620f8350ed2edc0c7b80085b80c9eb787132d))

## 0.1.0 (2026-02-25)


### Features

* add basic cli arguments to the module ([63088f2](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/63088f24535b3c8e1258901157382e8d9a45b745))
* initialize alembic ([21b050a](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/21b050a73101595f072592daca9b9653b28c4ea5))
* scaffold docker deployment ([0911c58](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/0911c58e8293e362d7ed0e161244fed9d0ce98ae))


### Bug Fixes

* avoid catching base exception ([8875acf](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/8875acf64ddd17bc683fefc8772c8a141db0e32e))
* dynamically load app version from metadata ([53840c8](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/53840c8b38d901d3d54e4b8ae1c2109f082d6418))
* fail early when no db connection can be made ([94b7868](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/94b786821af1f4875fa9496169e2cdef8d5a5797))


### Dependencies

* upgrade all version constraints ([44c73f7](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/44c73f7fd52c6668ca17cb113b3c9b25c22c5315))


### Documentation

* add pre-commit install to setup ([2540862](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/2540862958b60a370944d1df6c2125b953f219df))
* add project-specific agent instructions ([7affac1](https://github.com/SCF-Public-Goods-Maintenance/pg-atlas-backend/commit/7affac17248f52da50b196863aaa22ceb4480dd8))
