# (ns wizard.core)

#### (create-circuit input)

Creates a durable circuit given a directory, query and a circuit state storage type.
Wizard assumes that the directory is dedicated to this circuit's data. 
Returns a circuit instance if it is successfully created.
Usage: 
```clojure
(wizard.core/create-circuit {:id :low-inventory-items
                             :directory "/path/to/low-inventory-items"
                             :storage-type :wizard.storage/rocksdb
                             :query '[:find ?product ?name
                                      :where
                                      [?product :product/name ?name]
                                      [?product :product/count ?count]
                                      [(< ?count 100)]]})
```

#### (create-temp-circuit input)

Creates an in memory circuit with the state stored in an atom, useful for testing
        Usage: 
		```clojure
		(wizard.core/create-temp-circuit 
		   {:initialize? true ;; optional
            :data-source (wizard.data-source/datomic-source conn) ;; optional
            :query '[:find ?product ?name
                     :where
                     [?product :product/name ?name]
                     [?product :product/count ?count]
                     [(< ?count 100)]]})
         ```


#### (load-circuit input)
Loads an existing circuit given a location. 
The loaded circuit can then be updated with a transaction data or have it's result set read.

Usage: 
```clojure
(wizard.core/load-circuit {:directory "/path/to/low-inventory-items"})
```

# (ns wizard.data-source)

### (datomic-source conn)
Creates a data source from a datomic connection. Can be used to synchronize a circuit with the database.


# (ns wizard.circuit.core)

#### (transact circuit tx-data)

Transacts the given tx-data to the circuit. The result set is updated and the changeset in the form of a zset is returned.

Usage:
```clojure
(wizard.circuit/transact low-inventory-items [[:db/add 23 :product/count 98]
                                              [:db/retract 23 :product/count 103]])
-> #{[23 "Product name" true]}
```

#### (get-result circuit)

Returns the current computed result set for the circuit.

Usage:
```clojure
(wizard.circuit/get-result low-inventory-items)
-> #{[23 "Product name"]
     [45 "Another product name"]}
```

#### (get-result-range circuit [from] [from to])

Returns range of values in the result set
`from` and `to` are expressed as tuples, similar to `(d/datoms :eavt 123 ...`

Usage:
```clojure
(wizard.circuit/get-result-range low-inventory-items [23] [42])
-> #{[23 "Product name"]}
```

#### (get-result-index-range circuit [from] [from to])

Returns range of values in the result set
`from` and `to` are expressed as integer indexes, same as indexing into a vector
`from` is inclusive, `to` exclusive
Useful for pagination.

Usage:
```clojure
(wizard.circuit/get-result-index-range low-inventory-items 0 1)
-> #{[23 "Product name"]}
```

#### (get-result-count circuit)

Returns total number of rows in the result set

#### (sync-data-source circuit data-source)

Applies all datoms transacted since last sync using the data source (currently only datomic supported).

#### (initialize circuit data-source)

Applies all current datoms in the source to the circuit. This should be run when a new circuit is created and then kept up to date with (transact).









