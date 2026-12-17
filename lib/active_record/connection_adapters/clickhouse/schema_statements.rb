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

        # Connection-level failures worth a single retry on a fresh connection.
        RETRYABLE_CONNECTION_ERRORS = [Net::OpenTimeout, EOFError, Errno::ECONNRESET, IOError].freeze

        # Failures while opening the socket, before the request is sent. Safe to
        # retry for any statement. SocketError covers Socket::ResolutionError.
        CONNECT_ERRORS = [SocketError, Net::OpenTimeout, Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH].freeze
        CONNECT_RETRY_BACKOFF = 0.1 # seconds, multiplied by the attempt number

        # A proxy in front of ClickHouse (such as a load balancer) answers 502
        # or 503 when it couldn't get a response from the server. The query may
        # still have run, so only statements that read are retried. 504 isn't
        # retried: the proxy waited out its timeout and the query may still be
        # running.
        GATEWAY_ERROR_CODES = %w[502 503].freeze
        READ_QUERY = %r{\A(?:\s|/\*.*?\*/|--[^\n]*\n)*(?:SELECT|WITH|DESCRIBE|DESC|SHOW|EXISTS|EXPLAIN)\b}im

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

        def truncate_tables(*table_names)
          table_names -= views
          table_names -= dictionaries
          super(*table_names)
        end

        def execute_batch(statements, name = nil, **kwargs)
          statements.each do |statement|
            intent = QueryIntent.new(
              adapter: self,
              processed_sql: statement,
              name: name,
              batch: true,
              binds: kwargs[:binds] || [],
              prepare: kwargs[:prepare] || false,
              allow_async: kwargs[:async] || false,
              allow_retry: kwargs[:allow_retry] || false,
              materialize_transactions: kwargs[:materialize_transactions] != false
            )
            intent.execute!
            intent.finish
          end
        end

        # Execute an SQL query and save the result to a file in stream mode
        # @return [Tempfile]
        def execute_to_file(sql, name = nil, format: response_format, settings: {})
          intent = internal_build_intent(sql, name)

          with_response_format(format) do
            log(intent, [adapter_name, 'Stream', name].compact.join(' ')) do
              statement = Statement.new(sql, format: response_format)
              result = nil
              @lock.synchronize do
                req = Net::HTTP::Post.new("/?#{settings_params(settings)}", build_request_headers)
                @connection.start unless @connection.started?
                @connection.request(req, statement.formatted_sql) do |response|
                  result = statement.streaming_response(response)
                end
              end
              result
            end
          end
        end

        def _exec_insert(intent, sequence_name = nil, returning: nil) # :nodoc:
          apply_returning_to!(intent, returning)

          with_response_format(nil) do
            intent.execute!
            intent.raw_result
          end
        end

        def internal_exec_query(sql, name = nil, binds = [], prepare: false, async: false, allow_retry: false)
          connection_retries = 0
          begin
            cast_result(execute(sql, name))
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

        def exec_insert_all(inserter, name) # :nodoc:
          intent = internal_build_intent(inserter.to_sql, name)

          with_response_format(nil) do
            intent.execute!
            intent.raw_result
          end
        end

        def affected_rows(result)
          0
        end

        # @link https://clickhouse.com/docs/en/sql-reference/statements/alter/update
        def exec_update(sql, name = nil, _binds = [])
          execute(sql, name)
          0
        end

        # @link https://clickhouse.com/docs/en/sql-reference/statements/delete
        def delete(arel, name = nil, binds = [])
          intent = QueryIntent.new(adapter: self, arel: arel, name: name, binds: binds)

          log(intent, "#{adapter_name} #{name}") do
            statement = Statement.new(intent.processed_sql, format: response_format)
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
          result = do_system_execute("SHOW TABLES WHERE name NOT LIKE '.inner_id.%'", format: 'JSONCompactEachRowWithNamesAndTypes')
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

        def dictionaries(name = nil)
          result = do_system_execute("SHOW TABLES WHERE engine = 'Dictionary'", name)
          return [] if result.nil?
          result['data'].flatten
        end

        def functions
          result = do_system_execute("SELECT name FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name")
          return [] if result.nil?
          result['data'].flatten
        end

        def show_create_function(function)
          result = do_system_execute("SELECT create_query FROM system.functions WHERE origin = 'SQLUserDefined' AND name = '#{function}'")
          return if result.nil?

          result['data'].flatten.first.sub(/\ACREATE FUNCTION/, 'CREATE OR REPLACE FUNCTION')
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

        def do_system_execute(sql, name = nil, format: response_format, settings: {}, except_params: [])
          with_response_format(format) do
            log_with_debug(sql, [adapter_name, name].compact.join(' ')) do
              _raw_execute(sql, settings: settings, except_params: except_params)
            end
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
            intent = internal_build_intent("INSERT INTO #{sm_table} (version) VALUES (#{quote(version.to_s)})", "migrate_#{sm_table}")
            _exec_insert(intent)
          end

          inserting = (versions - migrated).select { |v| v < version }
          if inserting.any?
            if (duplicate = inserting.detect { |v| inserting.count(v) > 1 })
              raise "Duplicate migration #{duplicate}. Please renumber your migrations to resolve the conflict."
            end
            do_system_execute(insert_versions_sql(inserting), nil, format: nil, settings: {max_partitions_per_insert_block: [100, inserting.size].max})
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

        protected

        def table_structure(table_name)
          result = do_system_execute("DESCRIBE TABLE `#{table_name}`", format: "JSONCompactEachRowWithNamesAndTypes")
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

        def perform_query(raw_connection, intent)
          sql = intent.processed_sql
          result = with_read_retry(sql) { _raw_execute(sql) }
          verified!
          result
        end

        # The connection is kept alive between queries, so the server or a
        # proxy can drop it while it sits idle. A read is safe to send again,
        # so it gets one retry on a new connection. Rails edge runs queries
        # through `perform_query` rather than `internal_exec_query`, which is
        # where older versions get this retry.
        def with_read_retry(sql)
          retried = false
          begin
            yield
          rescue *RETRYABLE_CONNECTION_ERRORS => e
            raise unless READ_QUERY.match?(sql)
            raise ActiveRecord::ConnectionFailed, "Response: #{e.message}" if retried

            retried = true
            logger&.warn("[clickhouse-activerecord] retrying read query after connection failure (#{e.class}: #{e.message})")
            begin
              reconnect
            rescue StandardError
              nil
            end
            retry
          end
        end

        def cast_result(raw_result)
          columns = raw_result['meta'].map { |m| m['name'] }
          types = {}
          raw_result['meta'].each_with_index do |m, i|
            # need use column name and index after commit in 7.2:
            # https://github.com/rails/rails/commit/24dbf7637b1d5cd6eb3d7100b8d0f6872c3fee3c
            types[m['name']] = types[i] = type_map.lookup(m['type'])
          end
          ActiveRecord::Result.new(columns, raw_result['data'], types)
        end

        def schema_creation
          Clickhouse::SchemaCreation.new(self)
        end

        def create_table_definition(table_name, **options)
          Clickhouse::TableDefinition.new(self, table_name, **options)
        end

        def new_column_from_field(table_name, field, _definitions, slot = nil)
          type_metadata = fetch_type_metadata(field.sql_type)
          default_value = extract_value_from_default(field.default_expression, field.default_type)
          default_function = extract_default_function(field.default_expression)
          cast_type = lookup_cast_type(field.sql_type)
          default_value = cast_type.cast(default_value)

          args = [field.name]
          args << cast_type if ::ActiveRecord::version >= Gem::Version.new('8.1')
          args += [default_value, type_metadata, field.sql_type.include?('Nullable'), default_function]

          Clickhouse::Column.new(*args, codec: field.codec.presence, default_kind: field.default_type, slot: slot)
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

        def _raw_execute(sql, settings: {}, except_params: {})
          statement = Statement.new(sql, format: response_format)
          attempts = 0
          response = request(statement, settings: settings, except_params: except_params)
          while retry_gateway_error?(response, sql, attempts += 1)
            response = request(statement, settings: settings, except_params: except_params)
          end
          statement.processed_response(response)
        end

        def retry_gateway_error?(response, sql, attempt)
          return false unless GATEWAY_ERROR_CODES.include?(response.code)
          return false unless READ_QUERY.match?(sql)
          return false if attempt > connection_retries

          logger&.warn("[clickhouse-activerecord] retrying read after gateway error (attempt #{attempt}, HTTP #{response.code})")
          sleep(CONNECT_RETRY_BACKOFF * attempt)
          true
        end

        # Make HTTP request to ClickHouse server
        # @param [ActiveRecord::ConnectionAdapters::Clickhouse::Statement] statement
        # @param [Hash] settings
        # @param [Array] except_params
        # @return [Net::HTTPResponse]
        #
        # Net::HTTP opens a new socket inside #post whenever the kept-alive one
        # has gone stale, so a DNS hiccup or refused connect surfaces here.
        # Those failures happen before any bytes are sent, so the request is
        # retried (up to the `connection_retries` setting) for every statement,
        # writes included.
        def request(statement, settings: {}, except_params: [])
          with_connect_retries('request') do
            @lock.synchronize do
              @connection.post("/?#{settings_params(settings, except: except_params)}",
                               statement.formatted_sql,
                               build_request_headers(include_database: !except_params.include?(:database)))
            end
          end
        end

        # Retry the block when opening a socket fails (DNS, refused connect,
        # connect timeout), up to the `connection_retries` setting.
        def with_connect_retries(what)
          attempts = 0
          begin
            yield
          rescue *CONNECT_ERRORS => e
            raise if (attempts += 1) > connection_retries

            logger&.warn("[clickhouse-activerecord] retrying #{what} after connect failure (attempt #{attempts}, #{e.class}: #{e.message})")
            sleep(CONNECT_RETRY_BACKOFF * attempts)
            retry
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

          request_params.merge(block_settings)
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

          result = execute(sql)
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
