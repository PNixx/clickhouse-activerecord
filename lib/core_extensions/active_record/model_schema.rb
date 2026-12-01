# frozen_string_literal: true

module CoreExtensions
  module ActiveRecord
    module ModelSchema
      def attributes_builder
        return super if connection_db_config.adapter != 'clickhouse'

        # Keep omitted primary key columns out of records loaded by a partial SELECT.
        @clickhouse_attributes_builder ||= ::ActiveModel::AttributeSet::Builder.new(
          attribute_types, _default_attributes.except(*column_names)
        )
      end

      protected

      def reload_schema_from_cache(...)
        @clickhouse_attributes_builder = nil
        super
      end
    end
  end
end
