# Changelog

## [0.2.6](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.5...dlt-altertable-v0.2.6) (2026-12-29)


### Bug Fixes

* tell lakehouse catalogs from DuckDB databases in verify_catalog ([#55](https://github.com/altertable-ai/dlt-altertable/issues/55)) ([39a5de6](https://github.com/altertable-ai/dlt-altertable/commit/39a5de6a35249c49d66fb1e33f597a5cb9cd6439))


### Documentation

* recommend altertable-mock for testing pipelines ([#53](https://github.com/altertable-ai/dlt-altertable/issues/53)) ([d427128](https://github.com/altertable-ai/dlt-altertable/commit/d427128341381e625036cf26ef302d4a39f46abc))

## [0.2.5](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.4...dlt-altertable-v0.2.5) (2026-12-14)


### Features

* **layout:** apply Altertable sort hints ([#49](https://github.com/altertable-ai/dlt-altertable/issues/49)) ([59b9423](https://github.com/altertable-ai/dlt-altertable/commit/59b9423febc391436ef9f16ff8374a427957a39d))
* replace tables in one transaction ([#48](https://github.com/altertable-ai/dlt-altertable/issues/48)) ([9f15129](https://github.com/altertable-ai/dlt-altertable/commit/9f15129532fa02b5342dfd122463d2296b82ed22))
* support scd2 and delete-insert merges ([#47](https://github.com/altertable-ai/dlt-altertable/issues/47)) ([bff124c](https://github.com/altertable-ai/dlt-altertable/commit/bff124c584be7548c374416ab21fc3f3d2ce4eff))


### Bug Fixes

* filter flat merge rows before ranking by cursor ([#52](https://github.com/altertable-ai/dlt-altertable/issues/52)) ([e444938](https://github.com/altertable-ai/dlt-altertable/commit/e444938393fd159f525eec73a384c31c0dfc212a))

## [0.2.4](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.3...dlt-altertable-v0.2.4) (2026-11-26)


### Bug Fixes

* name the altertable destination in load info ([#42](https://github.com/altertable-ai/dlt-altertable/issues/42)) ([2237d21](https://github.com/altertable-ai/dlt-altertable/commit/2237d21d1dc6c04c7422aa2658cef727353515bd))

## [0.2.3](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.2...dlt-altertable-v0.2.3) (2026-11-19)


### Bug Fixes

* support dlt 1.32 loads ([#41](https://github.com/altertable-ai/dlt-altertable/issues/41)) ([dec1c46](https://github.com/altertable-ai/dlt-altertable/commit/dec1c465f24d97894aba436a62e5bc286429c633))


### Performance Improvements

* check the stored schema version in one request ([#40](https://github.com/altertable-ai/dlt-altertable/issues/40)) ([13e03cf](https://github.com/altertable-ai/dlt-altertable/commit/13e03cf4b9f91a8eae11b5fb9a6b5557bc209a39))


### Documentation

* sharpen the README pitch and settings ([#38](https://github.com/altertable-ai/dlt-altertable/issues/38)) ([2d7c1d9](https://github.com/altertable-ai/dlt-altertable/commit/2d7c1d9e3b1869616eb7fd27cd209884a23f998e))

## [0.2.2](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.1...dlt-altertable-v0.2.2) (2026-10-19)


### Features

* persist dlt descriptions as catalog comments ([#36](https://github.com/altertable-ai/dlt-altertable/issues/36)) ([72daa03](https://github.com/altertable-ai/dlt-altertable/commit/72daa039fbc7ec66bf4045250e9c89745ad34766))

## [0.2.1](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.2.0...dlt-altertable-v0.2.1) (2026-10-16)


### Bug Fixes

* support dlt 1.31 merges ([#34](https://github.com/altertable-ai/dlt-altertable/issues/34)) ([9ab0d1b](https://github.com/altertable-ai/dlt-altertable/commit/9ab0d1baaecc29e1871e48de8e969862a13a1d4b))

## [0.2.0](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.6...dlt-altertable-v0.2.0) (2026-10-16)


### ⚠ BREAKING CHANGES

* honor dlt dataset selection ([#33](https://github.com/altertable-ai/dlt-altertable/issues/33))

### Features

* honor dlt dataset selection ([#33](https://github.com/altertable-ai/dlt-altertable/issues/33)) ([f387661](https://github.com/altertable-ai/dlt-altertable/commit/f38766144d21f54b05eb6fceabd1323f6ccecba7))


### Bug Fixes

* classify Altertable API errors with dlt exceptions ([#30](https://github.com/altertable-ai/dlt-altertable/issues/30)) ([422b748](https://github.com/altertable-ai/dlt-altertable/commit/422b748693e7b484ac3e3839186a323c5f732adf))


### Code Refactoring

* improve integration test reliability ([#32](https://github.com/altertable-ai/dlt-altertable/issues/32)) ([9bbdfd0](https://github.com/altertable-ai/dlt-altertable/commit/9bbdfd0537ea0599963de3a3896727be65dd3871))

## [0.1.6](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.5...dlt-altertable-v0.1.6) (2026-10-02)


### Features

* configure dlt naming and nesting ([#26](https://github.com/altertable-ai/dlt-altertable/issues/26)) ([37a4430](https://github.com/altertable-ai/dlt-altertable/commit/37a44302ea70309a8a11f9c748306a2a184fe993))
* **layout:** apply Altertable partition hints ([#25](https://github.com/altertable-ai/dlt-altertable/issues/25)) ([4b36a75](https://github.com/altertable-ai/dlt-altertable/commit/4b36a75fef8db05c7d8b6f8dac99f0ca668d993e))
* support dlt nested merges and deletes ([#28](https://github.com/altertable-ai/dlt-altertable/issues/28)) ([61e6259](https://github.com/altertable-ai/dlt-altertable/commit/61e6259daa463202788968f6b8716f3e2bfb88e4))


### Bug Fixes

* **destination:** reject case-insensitive identifier collisions ([#29](https://github.com/altertable-ai/dlt-altertable/issues/29)) ([fd17d00](https://github.com/altertable-ai/dlt-altertable/commit/fd17d008359bb0cb8a32dc73caef97a28f6c8e79))
* **load:** drop resource tables on refresh ([#24](https://github.com/altertable-ai/dlt-altertable/issues/24)) ([1bdc868](https://github.com/altertable-ai/dlt-altertable/commit/1bdc8683e086b2e1c7f2d6396193d35d4519029d))


### Performance Improvements

* tune dlt performance defaults ([84af041](https://github.com/altertable-ai/dlt-altertable/commit/84af041f1946712adb997b9f7463157de7f6d15f))

## [0.1.5](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.4...dlt-altertable-v0.1.5) (2026-10-01)


### Bug Fixes

* **ci:** keep the lockfile in sync with releases ([09bef09](https://github.com/altertable-ai/dlt-altertable/commit/09bef09e986d40b4e54c2958428d9c768d29fd01))
* **load:** validate schema before loading ([6e9b8f5](https://github.com/altertable-ai/dlt-altertable/commit/6e9b8f5ed99293018ece6c6fdd1dd9cef502a382))
* **types:** preserve DuckDB column precision ([0bae23c](https://github.com/altertable-ai/dlt-altertable/commit/0bae23c086559a62cd4e5d91fc9cd707979da784))
* **verify:** report Arrow loads without load IDs ([0bae23c](https://github.com/altertable-ai/dlt-altertable/commit/0bae23c086559a62cd4e5d91fc9cd707979da784))


### Documentation

* shorten the README ([e665c5b](https://github.com/altertable-ai/dlt-altertable/commit/e665c5b49292adae5df4fc2680673c9acb853637))

## [0.1.4](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.3...dlt-altertable-v0.1.4) (2026-10-01)


### Features

* **state:** restore completed dlt pipeline state ([#15](https://github.com/altertable-ai/dlt-altertable/issues/15)) ([03b75cb](https://github.com/altertable-ai/dlt-altertable/commit/03b75cb3ba76e609dceca4604295f5d766e4bfa5))


### Bug Fixes

* **ci:** refresh the lockfile for the 0.1.3 release ([#13](https://github.com/altertable-ai/dlt-altertable/issues/13)) ([b1de48d](https://github.com/altertable-ai/dlt-altertable/commit/b1de48d1beff4f055b7c1a78aed02aba457001e5))

## [0.1.3](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.2...dlt-altertable-v0.1.3) (2026-08-25)


### Features

* **sink:** name the operation in upload errors ([#9](https://github.com/altertable-ai/dlt-altertable/issues/9)) ([bfe2538](https://github.com/altertable-ai/dlt-altertable/commit/bfe25385a3941bd477c8a3cefa33e1b1ed9f936a))
* **verify:** verify loads against the lakehouse ([#12](https://github.com/altertable-ai/dlt-altertable/issues/12)) ([79cb662](https://github.com/altertable-ai/dlt-altertable/commit/79cb6626b3508ce7d36e734c217883b8c416c7e4))


### Bug Fixes

* **sink:** refuse a nullable primary key instead of duplicating rows ([#8](https://github.com/altertable-ai/dlt-altertable/issues/8)) ([cf4fed2](https://github.com/altertable-ai/dlt-altertable/commit/cf4fed2ab9ca6d9258c4e2871e73fec9cd00dd5d))

## [0.1.2](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.1...dlt-altertable-v0.1.2) (2026-08-20)


### Bug Fixes

* uv.lock ([#6](https://github.com/altertable-ai/dlt-altertable/issues/6)) ([fcf8a51](https://github.com/altertable-ai/dlt-altertable/commit/fcf8a513701d4ff899f13f10bdf1b9f574a0c44f))

## [0.1.1](https://github.com/altertable-ai/dlt-altertable/compare/dlt-altertable-v0.1.0...dlt-altertable-v0.1.1) (2026-08-20)


### Features

* prepend dbt-altertable to the user agent ([#4](https://github.com/altertable-ai/dlt-altertable/issues/4)) ([6dd25fb](https://github.com/altertable-ai/dlt-altertable/commit/6dd25fb5bb15f36f67715a17b545792a3d8b1333))

## 0.1.0 (2026-08-18)


### Features

* add initial Altertable dlt destination ([5f01ded](https://github.com/altertable-ai/dlt-altertable/commit/5f01ded62b1b2a9249e395970db06d510ca2f047))
* declare one overridable configuration spec for the destination ([469431e](https://github.com/altertable-ai/dlt-altertable/commit/469431eaba9e52969ce5775a6191d664a28118d1))
* evolve target tables, adopt dlt naming, and fail fast on bad credentials ([fe27ade](https://github.com/altertable-ai/dlt-altertable/commit/fe27ade5cb18b6422c5b62529560df3476a27187))
* log schema changes, cap error bodies, and own aligned copies in a context manager ([9c1153d](https://github.com/altertable-ai/dlt-altertable/commit/9c1153da464d54887e2f5dc45b4eb38e6a6d892d))
* make the schema-query compute size configurable ([c12e7d6](https://github.com/altertable-ai/dlt-altertable/commit/c12e7d6355b57f8847fd90d0b3254e49d5baae9c))
* move the write path to the HTTP Lakehouse API ([44cc6d7](https://github.com/altertable-ai/dlt-altertable/commit/44cc6d7c9d4e1a9a60a2818a8a6f7bf0a4db6f26))


### Bug Fixes

* create missing target tables instead of relying on create_append ([e470e25](https://github.com/altertable-ai/dlt-altertable/commit/e470e25cb72e235d2dd958bf600eada0d724daaa))
* pad narrower files to the load schema before uploading ([4e717dd](https://github.com/altertable-ai/dlt-altertable/commit/4e717dd522caca3a6c95b8f68edc9a6046d8acc4))
* post merge files unpadded so omitted columns keep stored values ([08fd04b](https://github.com/altertable-ai/dlt-altertable/commit/08fd04bbde41420c5fa9e098c34c7a7b53245884))
* reject wei columns instead of creating lossy decimals ([9628e52](https://github.com/altertable-ai/dlt-altertable/commit/9628e52dd21265a2d53a453410aa0059c3b9e36e))
* require urllib3 2 for the large-block upload adapter ([f0ceffc](https://github.com/altertable-ai/dlt-altertable/commit/f0ceffc6984ff48f7e159feb0d0c6f178478b6ed))
* uncache created tables, mark the password secret, and reject comma key columns ([0604265](https://github.com/altertable-ai/dlt-altertable/commit/0604265856a82c658a09c692cd1f43a8e76203d4))


### Performance Improvements

* drop the ignored transaction wrapper and gate schema lookups per load ([591988b](https://github.com/altertable-ai/dlt-altertable/commit/591988b53207a2f408c3d60c3de384cfb8b1f7b8))
* stream uploads in 1MiB chunks ([713e274](https://github.com/altertable-ai/dlt-altertable/commit/713e27495fee783d749557865eaad0e7b27ec2ff))


### Documentation

* claim only the system tables that actually load ([80b185f](https://github.com/altertable-ai/dlt-altertable/commit/80b185fb1c21165c989f802395d3405101340634))
* correct retry semantics and harden the bootstrap example ([6c495d5](https://github.com/altertable-ai/dlt-altertable/commit/6c495d5ab5dc95bf0d79dea109705487adcca482))
* correct the transport, dependency, and retry contract prose ([f3cdc6a](https://github.com/altertable-ai/dlt-altertable/commit/f3cdc6a8d8ee6b17ba19ddd011ef76e6bb6f4134))
* count urllib3 among the dependencies ([a276f8b](https://github.com/altertable-ai/dlt-altertable/commit/a276f8b5cdba9a3cf5454c0051d5c8361789a13e))
* describe file alignment from the destination's side ([d446208](https://github.com/altertable-ai/dlt-altertable/commit/d446208f50cabab1017ccb35adffa342c2bf0ec1))
* drop the sandboxed HubSpot example from the repo ([d7d6d70](https://github.com/altertable-ai/dlt-altertable/commit/d7d6d7000a74a503a1a008cb7db6e86a7fe3ec41))
* **examples:** replace the shaped demo with the sandboxed HubSpot task ([7a6d615](https://github.com/altertable-ai/dlt-altertable/commit/7a6d6150b18de2b73740f190569e203f993f54c9))
* explain alignment and transport choices from the destination's side ([5097a31](https://github.com/altertable-ai/dlt-altertable/commit/5097a31a72ebbd76ec005eb38f884133ebda06c5))
* explain file padding from dlt's mid-load schema evolution ([64257bf](https://github.com/altertable-ai/dlt-altertable/commit/64257bfe3c15b15e529334b1e3d2ce139d239d83))
* rewrite the README for the first release ([ec6c507](https://github.com/altertable-ai/dlt-altertable/commit/ec6c50775907b654bfe25ff89fafb4c761e8b89d))
* sharpen the chunked reader docstring ([31ae100](https://github.com/altertable-ai/dlt-altertable/commit/31ae1005636a4a4c1c0a1654f738c17d21929dcb))
* state the blocksize intent without the benchmark number ([6b6cd17](https://github.com/altertable-ai/dlt-altertable/commit/6b6cd179ad74d10ba826949c5a750a5de61f6451))


### Code Refactoring

* adopt dlt's exception vocabulary for config and type errors ([358ae4c](https://github.com/altertable-ai/dlt-altertable/commit/358ae4c2f87cbac51e4a435e87cf2b9c59a62f92))
* apply the naming audit and type the session adapter ([5afdd2b](https://github.com/altertable-ai/dlt-altertable/commit/5afdd2b21e444e2f90e842ea1c76443867fac3d9))
* build aligned files with generic capabilities directly ([5510332](https://github.com/altertable-ai/dlt-altertable/commit/5510332479385319f749bd31529ad65124501a62))
* declare every behavior-shaping decorator default explicitly ([ec2440c](https://github.com/altertable-ai/dlt-altertable/commit/ec2440cfeda9ab0ecb2955d5bc7f1448c2beeaac))
* describe the env fallback without tying it to sandboxes ([2587f32](https://github.com/altertable-ai/dlt-altertable/commit/2587f3281ae0d8b3cc9b4c732f13b2b8c8da57aa))
* inject the resolved configuration and reuse dlt arrow and escape helpers ([b28daea](https://github.com/altertable-ai/dlt-altertable/commit/b28daea2d5e5dc7dbf5e26e3cb739551ba6bb10d))
* inline the merge strategy hint and name the dedup sort translation ([e9b56ca](https://github.com/altertable-ai/dlt-altertable/commit/e9b56ca668b9d4be3f28e9d8c21ae462c8487706))
* inline the session setup ([a2b1744](https://github.com/altertable-ai/dlt-altertable/commit/a2b1744e7dc2b0d495d57970ba01cbe977f3a2a1))
* let TemporaryDirectory own the aligned copy and state the real reason for precreation ([2585a6f](https://github.com/altertable-ai/dlt-altertable/commit/2585a6faf7a979a66bcf9810bee75d0f3214403b))
* name the environment fallback map for what it does ([160376e](https://github.com/altertable-ai/dlt-altertable/commit/160376ed38c8ff85033e60d7ceb478e810b75850))
* name the upload block size for the write it buffers ([0adef91](https://github.com/altertable-ai/dlt-altertable/commit/0adef91a5c6e605be595305d813f8b32c1fa8084))
* own table creation instead of relying on server modes ([8730f86](https://github.com/altertable-ai/dlt-altertable/commit/8730f86ff4230efc92e1918c4245ad612f5b039f))
* split transport and schema concerns and tune uploads via urllib3 blocksize ([314f1fe](https://github.com/altertable-ai/dlt-altertable/commit/314f1feab6cddbeffdfe30e73ee36a2c0b6a216f))
