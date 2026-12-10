# frozen_string_literal: true

RSpec.describe 'Transactions' do
  class TransactionModel < ActiveRecord::Base
    self.table_name = 'transaction_events'
  end

  before do
    connection = TransactionModel.connection
    connection.execute('DROP TABLE IF EXISTS transaction_events')
    connection.execute('CREATE TABLE transaction_events (event_name String) ENGINE = MergeTree ORDER BY event_name')
    TransactionModel.reset_column_information
  end

  after do
    TransactionModel.connection.execute('DROP TABLE IF EXISTS transaction_events')
  end

  def captured_sql
    statements = []
    trap = ->(_name, _started, _finished, _unique_id, payload) { statements << payload[:sql] }
    ActiveSupport::Notifications.subscribed(trap, 'sql.active_record') { yield }
    statements
  end

  it 'runs a nested transaction without sending SAVEPOINT' do
    sql = captured_sql do
      TransactionModel.transaction do
        TransactionModel.create!(event_name: 'outer')
        TransactionModel.transaction(requires_new: true) do
          TransactionModel.create!(event_name: 'inner')
        end
      end
    end

    expect(sql.grep(/SAVEPOINT/i)).to be_empty
    expect(TransactionModel.where(event_name: %w[outer inner]).count).to eq(2)
  end

  it 'rolls back a nested transaction without sending ROLLBACK TO SAVEPOINT' do
    sql = captured_sql do
      TransactionModel.transaction do
        TransactionModel.transaction(requires_new: true) do
          TransactionModel.create!(event_name: 'inner')
          raise ActiveRecord::Rollback
        end
      end
    end

    expect(sql.grep(/SAVEPOINT/i)).to be_empty
  end
end
