### Version 1.7.2 (Dec 01, 2026)

* Omit unselected primary key columns in ClickHouse models

### Version 1.7.1 (Nov 25, 2026)

* Compare ClickHouse server versions as versions, not floats #276
* Order structure dump by a dependency graph #267
* Close the HTTP session when a request is interrupted #282
* Apply relation settings to `insert_all` (#279)
* Keep the types of settings that Rails gives as strings (#286)
* Round-trip schema.rb functions and structure.sql dumps (#285)
* Retry any statement once when its connection fails to open (#283)
* Keep the query cache when a read misses it (#278)
* Pass sslca to Net::HTTP.start so the TLS handshake uses it. (#275)
* Fill the schema cache with one query instead of two per table (#284)

### Version 1.7.0 (Sep 29, 2026)

* Fix structure dump table sort
* Add configurable HTTP auth modes for ClickHouse requests in #240
* Parse column `DEFAULT` kinds in #246
* Honor unsigned: false on integer columns without a limit in #253
* Fix `@response_format` thread race in `with_response_format` in #251
* Implement URL-based configuration in #249
* Rails 8 compatibility fixes in #245
* Update specs in #244
* Add Float and Bool subtype support for Map OID in #237
* Fix TimeZoneConverter crash for Map OID attributes in #238
* Fix Map OID deserialize crash for already-parsed Date/DateTime values in #239
* Fix multi-column indexes in schema dumper in #234
* Use `lease_connection` instead of `connection` for Rails 7.2+ in #262
* Harden HTTP connection: open_timeout, TLS verification, retry, query limits in #266
* Detect Array columns via Column#array in #260
* Round-trip Float64 columns through the schema dumper in #269
* Add support for FINAL when joining tables in #261
* Clear the query cache when a raw statement writes in #271
* Treat DEFAULT NULL as a nil column default in #272

### Version 1.6.7 (Mar 5, 2026)

* Fix insert with default values in Ruby 4.0 and Rails 8.1

### Version 1.6.6 (Feb 16, 2026)

* Fix error: EOFError (end of file reached)
* Method `execute_to_file` will return `Tempfile` object

### Version 1.6.3 (Feb 04, 2026)

* Rename method `execute_streaming` to `execute_to_file`

### Version 1.6.2 (Jan 30, 2026)

* Add streaming request and save response to tmp file

### Version 1.6.1 (Jan 20, 2026)

* Fix prepare rake task on ClickHouse 24.6

### Version 1.6.0 (Jan 19, 2026)

* Support CSE (Common Scalar Expressions) in the `WITH` clause
* Fix regex to match FROM keyword, not column names containing 'from' #220
* Add JSON column type support #209
* Support execute_batch #216
* Add disconnect method to adapter #186
* Add check_current_protected_environment! to Tasks #222
* Do not truncate engines that cannot be truncated #226

### Version 1.5.1 (Nov 6, 2025)

* Fix rake tasks

### Version 1.5.0 (Nov 5, 2025)

* 🎉 Support for Rails 8.1
* Fix sql structure dump with `schema_migrations` #138
* Remove old tasks

### Version 1.4.0 (Sep 18, 2025)

* `CREATE OR REPLACE FUNCTION` in SQL schema dumps in #198
* Added shard config to handle replica path with shard in #201
* Add support for simple schema dumping in #203
* Unscope :final and :settings in #208
* Encapsulate format logic within Statement and helper classes in #162

### Version 1.3.1 (Feb 12, 2025)

 * Restore replace database from dump schema table creation

 ### Version 1.3.0 (Jan 24, 2025)

 * 🎉 Support for Rails 8.0 #189
 * Restore multi-line table definitions in structure dumps #187
 * Use a flag to track updates/deletes in SQL visitor #188

 ### Version 1.2.1 (Nov 18, 2024)

 * Maintain primary key type specificity in #183
 * Reliably sort functions, views, and materialized views in schema in #181
 * Improve function dumps in #179
 * Add support for integer limits in map type in #178
 * Add support for `request_settings` in create_table

 ### Version 1.2.0 (Oct 23, 2024)

 * Fix for function creation in `structure.sql` #166
 * Add `group_by_grouping_sets` query method #161
 * Add support for `CREATE FUNCTION` and `CREATE OR REPLACE FUNCTION`; the later in schema loading #146
 * Add support for `LIMIT BY` clause #169
 * Include column definitions in schema dump if the column name is not `id` #173
 * Add blank line after create_function in schema #170
 * Improve DB::Exception error handling #164
 * SchemaDumper adds materialized view destination #159
 * Add Array support to Map #158
 * Add support codec compression parameter #135

 ### Version 1.1.3 (Sep 27, 2024)

 * Fix schema dumper #163

 ### Version 1.1.2 (Aug 27, 2024)

* 🎉 Support for rails 7.2 #156
* Add method `views` for getting table `View` list in #152
* Add support for Map datatype in #144
* Add support window named functions
* Fix schema dumper default values for number
* Normalize table name in schema dump in #148
* Noop savepoint functionality in #150
* Fix `#find_by` in #153
* Add RSpec configure
* Fix detect model primary key

### Version 1.0.7 (Apr 27, 2024)

* Support table indexes
* Fix non-canonical UUID by [@PauloMiranda98](https://github.com/PauloMiranda98) in (#117)
* Fix precision loss due to JSON float parsing by [@jenskdsgn](https://github.com/jenskdsgn) in (#129)
* Support functions by [@felix-dumit](https://github.com/felix-dumit) in (#120)
* Hotfix/rails71 change column by [@trumenov](https://github.com/trumenov) in (#132)
* Fix DB tasks

### Version 1.0.5 (Mar 14, 2024)

* GitHub workflows
* Fix injection internal and schema classes for rails 7
* Add support for binary string by [@PauloMiranda98](https://github.com/PauloMiranda98) in (#116)

### Version 1.0.4 (Feb 2, 2024)

* Use ILIKE for `model.arel_table[:column]#matches` by [@stympy](https://github.com/stympy) in (#115)
* Fixed `insert_all` for array column (#71)
* Register Bool and UUID in type map by [@lukinski](https://github.com/lukinski) in (#110)
* Refactoring `final` method
* Support update & delete for clickhouse from version 23.3 and newer (#93)

### Version 1.0.0 (Nov 29, 2023)

 * Full support Rails 7.1+
 * Full support primary or multiple databases

### Version 0.6.0 (Oct 19, 2023)

 * Added `Bool` column type instead `Uint8` (#78). Supports ClickHouse 22+ database only
 * Added `final` method (#81) (The `ar_internal_metadata` table needs to be deleted after a gem update)
 * Added `settings` method (#82)
 * Fixed convert aggregation type (#92)
 * Fixed raise error not database exist (#91)
 * Fixed internal metadata update (#84)

### Version 0.5.10 (Jun 22, 2022)

 * Fixes to create_table method (#70)
 * Added support for rails 7 (#65)
 * Use ClickHouse default KeepAlive timeout of 10 seconds (#67)

### Version 0.5.6 (Oct 25, 2021)

 * Added auto creating service distributed tables and additional options for creating view [@ygreeek](https://github.com/ygreeek)
 * Added default user agent

### Version 0.5.3 (Sep 22, 2021)

 * Fix replica cluster for a new syntax MergeTree
 * Fix support rails 5.2 on alter table
 * Support array type of column
 * Support Rails 6.1.0 [@bdevel](https://github.com/bdevel)

### Version 0.4.10 (Mar 10, 2021)

 * Support ClickHouse 20.9+
 * Fix schema create / dump
 * Support all integer types through :limit and :unsigned [@bdevel](https://github.com/bdevel)

### Version 0.4.4 (Sep 23, 2020)

 * Full support migration and rollback database
 * Support cluster and replica. Auto inject to SQL queries.
 * Fix schema dump/load
 * Can dump schema for using PostgreSQL

### Version 0.3.10 (Dec 20, 2019)

 * Support structure dump/load [@StoneGod](https://github.com/StoneGod)

### Version 0.3.6 (Sep 2, 2019)

 * Support Rails 6.0
 * Fix relation `last` method

### Version 0.3.4 (Jun 28, 2019)

 * Fix DateTime sql format without microseconds for Rails 5.2
 * Support ssl connection
 * Migration support
 * Rake tasks for create / drop database

### Version 0.3.0 (Nov 27, 2018)

 * Support materialized view
 * Aggregated functions for view
 * Schema dumper with SQL create table
 * Added migrations support [@Bugagazavr](https://github.com/Bugagazavr)

### Version 0.2.0 (Oct 3, 2017)

 * Support Rails 5.0

### Version 0.1.2 (Sep 27, 2017)

 * Fix Big Int type

### Version 0.1.0 (Aug 31, 2017)

 * Initial release
