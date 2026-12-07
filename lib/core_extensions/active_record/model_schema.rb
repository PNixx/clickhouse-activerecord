# frozen_string_literal: true

module CoreExtensions
  module ActiveRecord
    module ModelSchema
      def attributes_builder
        return super unless clickhouse_model?

        # Keep omitted primary key columns out of records loaded by a partial SELECT.
        @clickhouse_attributes_builder ||= ::ActiveModel::AttributeSet::Builder.new(
          attribute_types, _default_attributes.except(*column_names)
        )
      end

      protected

      def reload_schema_from_cache(...)
        @clickhouse_attributes_builder = nil
        @clickhouse_model = nil
        super
      end

      private

      # Rails calls `attributes_builder` once per loaded record, on every model of every adapter,
      # and `connection_db_config` looks up the connection pool. Decide the adapter once per class.
      def clickhouse_model?
        @clickhouse_model = connection_db_config.adapter == 'clickhouse' if @clickhouse_model.nil?
        @clickhouse_model
      end
    end
  end
end
