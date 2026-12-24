(ns wizard.core
  (:require
   [clojure.string :as str]
   [caudex.circuit :as c]
   [caudex.utils :as c.util]
   [wizard.circuit.state :as c.state]
   [clojure.walk :as walk]
   [wizard.circuit-impl-inline :as impl]
   [wizard.circuit.core :as circuit]
   #?(:clj [clojure.java.io :as io])
   #?(:clj [wizard.rocksdb.circuit-state :as r.db])))


#?(:clj
   (do
     (defn- ensure-location [directory circuit-def data-dir]
       (let [_ (io/make-parents circuit-def)
             _ (io/make-parents (str data-dir "/file.txt"))
             f (io/file directory)
             data-f (io/file data-dir)
             graph (io/file (str directory "/graph.edn"))]
         (cond
           (not (and (.exists f)
                     (.isDirectory f)
                     (.canWrite f)))
           (throw (ex-info (str "Directory " directory " not writable") {}))
           (not (and (.exists data-f)
                     (.isDirectory data-f)
                     (.canWrite data-f)))
           (throw (ex-info (str "Directory " data-f " not writable") {}))
           (not (empty? (.list data-f)))
           (throw (ex-info (str "Directory " data-f " is not empty") {}))
           (.exists (io/file circuit-def))
           (throw (ex-info (str "Circuit definition already exists, please clear " directory) {}))
           (.exists (io/file graph))
           (throw (ex-info (str directory "/graph.edn already exists, please clear " directory) {})))))

     (defn load-circuit
       "Loads an existing circuit given a location. 
        The loaded circuit can then be updated with a transaction data or have it's result set read.
        Usage: (wizard.core/load-circuit {:directory \"/path/to/low-inventory-items\"})"
       [{:keys! [directory] {:keys [fn-body query]} :initialize}]
       (let [{:keys! [storage-type]} (-> directory
                                         (str "/manifest.edn")
                                         slurp
                                         read-string
                                         eval)
             data-dir (str directory "/data")
             circuit-fn-body (-> directory
                                 (str "/circuit.cljc")
                                 slurp)
             circuit-fn (-> circuit-fn-body read-string eval)
             circuit-graph (-> directory
                               (str "/graph.edn")
                               slurp
                               read-string
                               (c.util/edn->circuit))
             circuit-state (case storage-type
                             :wizard.storage/rocksdb (r.db/rocksdb-state data-dir circuit-graph)
                             :wizard.storage/atom (c.state/atom-state circuit-graph)
                             (throw (ex-info "No matching storage backend found" {:storage storage-type})))
             circuit-impl (circuit/->CircuitImpl circuit-fn circuit-state)
             _ (when (and fn-body query)
                 (circuit/record-circuit-fn circuit-impl query fn-body))]
         (cond
           ;; The atom backend holds the fn SHA in memory only, so a freshly
           ;; loaded circuit has nothing recorded to verify against.
           (= :wizard.storage/atom storage-type)
           circuit-impl

           (circuit/verify-circuit-fn circuit-impl circuit-fn-body)
           circuit-impl

           :else
           (throw (ex-info "Circuit function SHA does not match the stored version" {})))))

     (defn create-circuit
       "Creates a durable circuit given a directory, query and a circuit state storage type
        Wizard assumes that the directory is dedicated to this circuit's data. 
        Usage: (wizard.core/create-circuit {:id :low-inventory-items
                                            :directory \"/path/to/low-inventory-items\"
                                            :storage-type :wizard.storage/rocksdb
                                            :initialize? true ;; optional
                                            :data-source (wizard.data-source/datomic-source conn) ;; optional
                                            :query '[:find ?product ?name
                                                     :where
                                                     [?product :product/name ?name]
                                                     [?product :product/count ?count]
                                                     [(< ?count 100)]]})"
       [{:keys! [id directory storage-type query] :keys [initialize? data-source rules]}]
       (let [directory (str (if (str/starts-with? directory "/")
                              ""
                              (str (.getCanonicalPath (io/file "")) "/"))
                            directory)
             circuit-def (str directory "/circuit.cljc")
             data-dir (str directory "/data")
             _ (ensure-location directory circuit-def data-dir)
             circuit-graph (c/build-circuit query rules)
             circuit-fn-body (pr-str
                              (walk/macroexpand-all
                               (list `impl/reify-circuit circuit-graph)))
             manifest (cond-> {:query `'~query :storage-type storage-type}
                        id (assoc :id id)
                        rules (assoc :rules `'~rules))
             _ (spit circuit-def circuit-fn-body)
             _ (spit (str directory "/manifest.edn") (pr-str manifest))
             _ (spit (str directory "/graph.edn")
                     (pr-str (c.util/circuit->edn circuit-graph)))
             circuit (load-circuit {:directory directory
                                    :initialize {:query query
                                                 :fn-body circuit-fn-body}})]
         (when (true? initialize?)
           (if data-source
             (circuit/initialize circuit data-source)
             (throw (ex-info "No data source provided for initialization" {}))))
         circuit))

     (defn create-temp-circuit
       "Creates an in memory circuit with the state stored in an atom, useful for testing
        Usage: (wizard.core/create-temp-circuit {:initialize? true ;; optional
                                                 :data-source (wizard.data-source/datomic-source conn) ;; optional
                                                 :query '[:find ?product ?name
                                                          :where
                                                          [?product :product/name ?name]
                                                          [?product :product/count ?count]
                                                          [(< ?count 100)]]})"
       [{:keys! [query] :keys [initialize? data-source rules]}]
       (let [circuit-graph (c/build-circuit query rules)
             circuit-fn (eval
                         (walk/macroexpand-all
                          (list `impl/reify-circuit circuit-graph)))
             circuit-state (c.state/atom-state circuit-graph)
             circuit (circuit/->CircuitImpl circuit-fn circuit-state)]
         (when (true? initialize?)
           (if data-source
             (circuit/initialize circuit data-source)
             (throw (ex-info "No data source provided for initialization" {}))))
         circuit))))

