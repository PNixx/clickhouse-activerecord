module ActiveRecord
  module ConnectionAdapters
    module Clickhouse
      module Quoting
        extend ActiveSupport::Concern

        def quote_string(value)
          quoted = super
          return quoted unless value.encoding == Encoding::BINARY

          # Keep binary literals ASCII-only so Arel can append UTF-8 fragments.
          # Escape after super so the generated ClickHouse escapes stay intact.
          quoted.gsub(/[\x80-\xFF]/n) { |char| "\\x#{char.unpack1('H*')}" }
        end

        module ClassMethods # :nodoc:
          def quote_column_name(name)
            name.to_s.include?('.') ? "`#{name}`" : name.to_s
          end

          def quote_table_name(name)
            name.to_s
          end
        end
      end
    end
  end
end
