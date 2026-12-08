# frozen_string_literal: true

require 'base64'
require 'net/http'
require 'clickhouse-activerecord/version'

module ActiveRecord
  module ConnectionAdapters
    module Clickhouse
      module SchemaStatements
        HTTP_AUTH_QUERY_PARAMS = :query_params
        HTTP_AUTH_BASIC = :basic
        HTTP_AUTH_X_HEADERS = :x_clickhouse_headers
        HTTP_AUTH_TYPES = [HTTP_AUTH_QUERY_PARAMS, HTTP_AUTH_BASIC, HTTP_AUTH_X_HEADERS].freeze

        # Same threshold as `primary_keys`: before it the primary key is guessed from the column
        # named `id`, which `system.columns` cannot reproduce.
        BULK_SCHEMA_MIN_VERSION = Gem::Version.new('23.4')

        # Connection-level failures worth a single retry of a read on a fresh connection. With
        # `retry_on_connect_error`, `with_http_session` retries Net::OpenTimeout first, so a read sees
        # it here only when that setting is off.
        RETRYABLE_CONNECTION_ERRORS = [Net::OpenTimeout, EOFError, Errno::ECONNRESET, IOError].freeze

        # The connection fails to open, before Net::HTTP writes the request. Nothing reached the
        # server, so with `retry_on_connect_error` every statement, a write included, retries once
        # on these.
        CONNECT_ERRORS = [Net::OpenTimeout, SocketError, Errno::ECONNREFUSED].freeze

        def with_settings(**settings)
          @block_settings ||= {}
          prev_settings = @block_settings
          @block_settings = @block_settings.merge(settings)
          yield
        ensure
          @block_settings = prev_settings
        end

        # Request a specific format for the duration of the provided block.
        # Pass `nil` to explicitly send the SQL statement without a `FORMAT` clause.
        # @param [String, nil] format
        #
        # @example Specify CSVWithNamesAndTypes format
        #   with_response_format('CSVWithNamesAndTypes') do
        #     Table.connection.execute('SELECT * FROM table')
        #   end
        #   # sends and executes "SELECT * FROM table FORMAT CSVWithNamesAndTypes"
        #
        # @example Specify no format
        #  with_response_format(nil) do
        #    Table.connection.execute('SELECT * FROM table')
        #   end
        #   # sends and executes "SELECT * FROM table"
        def with_response_format(format)
          stack = response_format_stack
          stack.push(format)
          yield
        ensure
          stack.pop
        end

        def execute(sql, name = nil, format: response_format, settings: {})
          execute_statement(sql, name, format: format, settings: settings)
        end

        def execute_batch(statements, name = nil, **kwargs)
          statements.each do |statement|
            execute(statement, name, **kwargs)
          end
        end

        # Execute an SQL query and save the result to a file in stream mode
        # @return [Tempfile]
        def execute_to_file(sql, name = nil, format: response_format, settings: {})
          with_response_format(format) do
            log(sql, [adapter_name, 'Stream', name].compact.join(' ')) do
              statement = Statement.new(sql, format: response_format)
              result = nil
              with_http_session do
                req = Net::HTTP::Post.new("/?#{settings_params(settings)}", build_request_headers)
                @connection.request(req, statement.formatted_sql) do |response|
                  result = statement.streaming_response(response)
                end
              end
              result
            end
          end
        end

        def exec_insert(sql, name = nil, _binds = [], _pk = nil, _sequence_name = nil, returning: nil)
          new_sql = sql.sub(/ (DEFAULT )?VALUES/, " VALUES")
          with_response_format(nil) { execute(new_sql, name) }
          nil
        end

        # Rails 8.1's `query` passes `materialize_transactions:`. ClickHouse has no transaction to
        # materialize, so this method ignores the keyword.
        def internal_exec_query(sql, name = nil, binds = [], prepare: false, async: false, allow_retry: false, materialize_transactions: true)
          connection_retries = 0
          begin
            # `select_all` reaches here on each cache miss, so this must not clear the cache.
            result = execute_statement(sql, name)
            columns = result['meta'].map { |m| m['name'] }
            types = {}
            result['meta'].each_with_index do |m, i|
              # need use column name and index after commit in 7.2:
              # https://github.com/rails/rails/commit/24dbf7637b1d5cd6eb3d7100b8d0f6872c3fee3c
              types[m['name']] = types[i] = type_map.lookup(m['type'])
            end
            ActiveRecord::Result.new(columns, result['data'], types)
          rescue ActiveRecord::ActiveRecordError => e
            raise e
          rescue Net::ReadTimeout => e
            raise ActiveRecord::AdapterTimeout, "Response: #{e.message}"
          rescue *RETRYABLE_CONNECTION_ERRORS => e
            raise ActiveRecord::ConnectionFailed, "Response: #{e.message}" if connection_retries.positive?

            connection_retries += 1
            logger&.warn("[clickhouse-activerecord] retrying read query after connection failure (#{e.class}: #{e.message})")
            begin
              reconnect
            rescue StandardError
              nil
            end
            retry
          rescue StandardError => e
            raise ActiveRecord::ActiveRecordError, "Response: #{e.message}"
          end
        end

        def exec_insert_all(sql, name)
          with_response_format(nil) { execute(sql, name) }
          true
        end

        # @link https://clickhouse.com/docs/en/sql-reference/statements/alter/update
        def exec_update(sql, name = nil, _binds = [])
          execute(sql, name)
          0
        end

        # @link https://clickhouse.com/docs/en/sql-reference/statements/delete
        def exec_delete(sql, name = nil, _binds = [])
          log(sql, "#{adapter_name} #{name}") do
            statement = Statement.new(sql, format: response_format)
            res = request(statement)
            begin
              data = JSON.parse(res.header['x-clickhouse-summary'])
              data['result_rows'].to_i
            rescue JSON::ParserError
              0
            end
          end
        end

        def tables(name = nil)
          result = do_system_execute("SHOW TABLES WHERE name NOT LIKE '.inner_id.%'", name)
          return [] if result.nil?
          result['data'].flatten
        end

        def views(name = nil)
          result = do_system_execute("SHOW TABLES WHERE engine = 'View'", name)
          return [] if result.nil?
          result['data'].flatten
        end

        def materialized_views(name = nil)
          result = do_system_execute("SHOW TABLES WHERE engine = 'MaterializedView'", name)
          return [] if result.nil?
          result['data'].flatten
        end

        def functions
          result = do_system_execute("SELECT name FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name")
          return [] if result.nil?
          result['data'].flatten
        end

        def show_create_function(function)
          result = do_system_execute("SELECT create_query FROM system.functions WHERE origin = 'SQLUserDefined' AND name = #{quote(function)}")
          return if result.nil?

          result['data'].flatten.first&.sub(/\ACREATE FUNCTION/, 'CREATE OR REPLACE FUNCTION')
        end

        # The body that `create_function` takes. Raises on a definition in any other shape, because a
        # whole statement passed back as the body fails only when it runs.
        def function_body(function)
          sql = show_create_function(function)
          return if sql.nil?

          match = sql.match(/\ACREATE OR REPLACE FUNCTION `?#{Regexp.escape(function)}`? AS (.*)\z/m)
          raise ActiveRecord::ActiveRecordError, "Unexpected definition for function #{function}: #{sql}" unless match

          match[1].strip
        end

        def table_options(table)
          sql = show_create_table(table)
          { options: sql.gsub(/^(?:.*?)(?:ENGINE = (.*?))?( AS SELECT .*?)?$/, '\\1').presence, as: sql.match(/^CREATE (?:.*?) AS (SELECT .*?)$/).try(:[], 1) }.compact
        end

        # Not indexes on clickhouse
        def indexes(table_name, name = nil)
          []
        end

        def add_index_options(table_name, expression, **options)
          options.assert_valid_keys(:name, :type, :granularity, :first, :after, :if_not_exists, :if_exists)

          validate_index_length!(table_name, options[:name])

          IndexDefinition.new(table_name, options[:name], expression, options[:type], options[:granularity], first: options[:first], after: options[:after], if_not_exists: options[:if_not_exists], if_exists: options[:if_exists])
        end

        def data_sources
          tables
        end

        def do_system_execute(sql, name = nil, except_params: [])
          log_with_debug(sql, [adapter_name, name].compact.join(' ')) do
            raw_execute(sql, except_params: except_params)
          end
        end

        def do_execute(sql, name = nil, format: DEFAULT_RESPONSE_FORMAT, settings: {})
          ActiveRecord.deprecator.warn(<<~MSG.squish)
            `do_execute` is deprecated and will be removed in an upcoming release.
            Please use `execute` instead.
          MSG
          execute(sql, name, format: format, settings: settings)
        end

        if ::ActiveRecord::version >= Gem::Version.new('7.2')
          def schema_migration
            pool.schema_migration
          end

          def migration_context
            pool.migration_context
          end

          def internal_metadata
            pool.internal_metadata
          end
        end

        def assume_migrated_upto_version(version, migrations_paths = nil)
          version = version.to_i
          sm_table = quote_table_name(schema_migration.table_name)

          migrated = migration_context.get_all_versions
          versions = migration_context.migrations.map(&:version)

          unless migrated.include?(version)
            exec_insert "INSERT INTO #{sm_table} (version) VALUES (#{quote(version.to_s)})", nil, nil
          end

          inserting = (versions - migrated).select { |v| v < version }
          if inserting.any?
            if (duplicate = inserting.detect { |v| inserting.count(v) > 1 })
              raise "Duplicate migration #{duplicate}. Please renumber your migrations to resolve the conflict."
            end
            execute(insert_versions_sql(inserting), nil, format: nil, settings: {max_partitions_per_insert_block: [100, inserting.size].max})
          end
        end

        # Fix insert_all method
        # https://github.com/PNixx/clickhouse-activerecord/issues/71#issuecomment-1923244983
        def with_yaml_fallback(value) # :nodoc:
          if value.is_a?(Array) || value.is_a?(Hash)
            value
          else
            super
          end
        end

        # Read the columns and primary keys of every table in one request for the duration of
        # the block. Lookups for a table inside the block are answered from that result; a table
        # the result does not contain still falls back to its own request.
        # Servers older than BULK_SCHEMA_MIN_VERSION keep the request per table.
        def with_bulk_schema_load
          return yield if @bulk_schema || Gem::Version.new(server_version) < BULK_SCHEMA_MIN_VERSION

          begin
            @bulk_schema = load_bulk_schema
            yield
          ensure
            @bulk_schema = nil
          end
        end

        protected

        def table_structure(table_name)
          return @bulk_schema[:structures][table_name] if @bulk_schema&.dig(:structures, table_name)

          result = do_system_execute("DESCRIBE TABLE `#{table_name}`", table_name)
          data = result['data']

          raise ActiveRecord::StatementInvalid, "Could not find table '#{table_name}'" if data.empty?

          data.map do |row|
            Clickhouse::DescribedColumn.new(
              name: row[0],
              sql_type: row[1],
              default_type: row[2],
              default_expression: row[3],
              comment: row[4],
              codec: row[5],
            )
          end
        end

        def column_definitions(table_name)
          table_structure(table_name).reject(&:ephemeral?)
        end

        private

        # One query for all tables. It gives what `DESCRIBE TABLE` gives for the columns (same
        # order, ephemeral columns included) and what `SHOW COLUMNS` gives for the primary keys
        # (alphabetical). Same table filter as `tables`.
        def load_bulk_schema
          result = do_system_execute(<<~SQL.squish, 'SCHEMA')
            SELECT table, name, type, default_kind, default_expression, comment, compression_codec, is_in_primary_key
            FROM system.columns
            WHERE database = currentDatabase() AND table NOT LIKE '.inner_id.%'
            ORDER BY table, position
          SQL

          schema = { structures: {}, primary_keys: {} }
          result['data'].each do |table, name, type, default_kind, default_expression, comment, codec, in_primary_key|
            (schema[:structures][table] ||= []) << Clickhouse::DescribedColumn.new(
              name: name,
              sql_type: type,
              default_type: default_kind,
              default_expression: default_expression,
              comment: comment,
              # `system.columns` wraps the codec as `CODEC(...)`, `DESCRIBE TABLE` does not
              codec: codec.sub(/\ACODEC\((.*)\)\z/m, '\1'),
            )
            keys = (schema[:primary_keys][table] ||= [])
            keys << name if in_primary_key.to_i == 1
          end
          schema[:primary_keys].each_value(&:sort!)
          schema
        end

        def schema_creation
          Clickhouse::SchemaCreation.new(self)
        end

        def create_table_definition(table_name, **options)
          Clickhouse::TableDefinition.new(self, table_name, **options)
        end

        def new_column_from_field(table_name, field, _definitions)
          type_metadata = fetch_type_metadata(field.sql_type)
          default_value = extract_value_from_default(field.default_expression, field.default_type)
          default_function = extract_default_function(field.default_expression)
          cast_type = lookup_cast_type(field.sql_type)
          default_value = cast_type.cast(default_value)

          args = [field.name]
          args << cast_type if ::ActiveRecord::version >= Gem::Version.new('8.1')
          args += [default_value, type_metadata, field.sql_type.include?('Nullable'), default_function]

          Clickhouse::Column.new(*args, codec: field.codec.presence, default_kind: field.default_type)
        end

        def extract_value_from_default(default_expression, default_type)
          return nil if default_type != 'DEFAULT' || default_expression.blank?
          return nil if default_expression == 'NULL'
          return nil if has_default_function?(default_expression)

          # Convert string
          return $1 if default_expression.match(/^'(.*?)'$/)

          default_expression
        end

        def extract_default_function(default) # :nodoc:
          default if has_default_function?(default)
        end

        def has_default_function?(default) # :nodoc:
          (%r{\w+\(.*\)} === default)
        end

        # `execute` without the cache-clearing wrapper ClickhouseAdapter puts on it. Not named
        # `internal_execute`: Rails calls that with positional binds and `allow_retry:`.
        def execute_statement(sql, name = nil, format: response_format, settings: {})
          with_response_format(format) do
            log(sql, [adapter_name, name].compact.join(' ')) do
              raw_execute(sql, settings: settings)
            end
          end
        end

        def raw_execute(sql, settings: {}, except_params: [])
          statement = Statement.new(sql, format: response_format)
          response = request(statement, settings: settings, except_params: except_params)
          statement.processed_response(response)
        end

        # Make HTTP request to ClickHouse server
        # @param [ActiveRecord::ConnectionAdapters::Clickhouse::Statement] statement
        # @param [Hash] settings
        # @param [Array] except_params
        # @return [Net::HTTPResponse]
        def request(statement, settings: {}, except_params: [])
          with_http_session do
            @connection.post("/?#{settings_params(settings, except: except_params)}",
                             statement.formatted_sql,
                             build_request_headers(include_database: !except_params.include?(:database)))
          end
        end

        # The connection can fail to open in `start` or, when Net::HTTP reopens a stale keep-alive
        # socket, inside the yielded request. Both happen before Net::HTTP writes the request, so with
        # `retry_on_connect_error` the whole block runs again on a new session.
        #
        # Any other Exception, an interrupt included, also finishes the session: the reply left unread
        # on the keep-alive socket would otherwise answer the next request.
        def with_http_session
          connect_retries = 0
          @lock.synchronize do
            begin
              @connection.start unless @connection.started?
              yield
            rescue *CONNECT_ERRORS => e
              @connection.finish if @connection.started?
              raise unless @retry_on_connect_error
              raise ActiveRecord::ConnectionNotEstablished, "Response: #{e.message}" if connect_retries.positive?

              connect_retries += 1
              logger&.warn("[clickhouse-activerecord] retrying statement after the connection failed to open (#{e.class}: #{e.message})")
              retry
            rescue Exception
              @connection.finish if @connection.started?
              raise
            end
          end
        end

        def log_with_debug(sql, name = nil)
          return yield unless @debug
          log(sql, "#{name} (system)") { yield }
        end

        # The response format that should be applied to the next request.
        # Reads the per-thread override pushed by `with_response_format`, falling
        # back to the adapter-level default when no override is in scope.
        def response_format
          stack = response_format_stack
          stack.empty? ? @default_response_format : stack.last
        end

        def response_format_stack
          key = (@response_format_stack_key ||= :"clickhouse_response_format_stack_#{object_id}")
          Thread.current[key] ||= []
        end

        def settings_params(settings = {}, except: [])
          request_params = @connection_config || {}
          block_settings = @block_settings || {}

          case @http_auth
          when HTTP_AUTH_BASIC
            request_params = request_params.except(:user, :password)
          when HTTP_AUTH_X_HEADERS
            request_params = request_params.except(:user, :password, :database)
          end

          request_params.merge(@default_settings || {})
                        .merge(block_settings)
                        .merge(settings)
                        .except(*except)
                        .to_param
        end

        def build_request_headers(include_database: true)
          request_headers = {
            'Content-Type' => 'application/x-www-form-urlencoded',
            'User-Agent' => ClickhouseAdapter::USER_AGENT
          }

          case @http_auth
          when HTTP_AUTH_BASIC
            if @config[:username] && @config[:password]
              credentials = Base64.strict_encode64("#{@config[:username]}:#{@config[:password]}")
              request_headers['Authorization'] = "Basic #{credentials}"
            end
          when HTTP_AUTH_X_HEADERS
            request_headers['X-ClickHouse-User'] = @config[:username].to_s if @config[:username]
            request_headers['X-ClickHouse-Key'] = @config[:password].to_s if @config[:password]
            request_headers['X-ClickHouse-Database'] = @config[:database].to_s if include_database && @config[:database]
          end

          request_headers
        end

        # Returns a hash of table names to their engine types
        def table_engines(table_names = nil)
          table_names_sql = if table_names.present?
            "AND name IN (#{table_names.map { |name| "'#{name}'" }.join(', ')})"
          end

          sql = <<~SQL
            SELECT name, engine FROM system.tables
            WHERE database = currentDatabase()
            #{table_names_sql}
          SQL

          result = do_system_execute(sql)
          return {} if result.nil?

          result['data'].to_h { |row| [row[0], row[1]] }
        end

        # @see https://clickhouse.com/docs/sql-reference/statements/truncate
        # Additionally add 'Dictionary' because it is returned from 'show tables'.
        TRUNCATE_UNSUPPORTED_ENGINES = %w[View File URL Buffer Null Dictionary].freeze

        def build_truncate_statements(table_names)
          engines = table_engines(table_names)
          tables_to_truncate = table_names.select do |table_name|
            engine = engines[table_name]
            engine.nil? || !TRUNCATE_UNSUPPORTED_ENGINES.include?(engine)
          end

          super(tables_to_truncate)
        end
      end
    end
  end
end
