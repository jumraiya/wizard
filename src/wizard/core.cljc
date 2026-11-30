(ns wizard.core
  (:require
   [caudex.circuit :as c]
   [caudex.utils :as c.utils]
   [clojure.edn :as edn]
   #?(:clj [datomic.api :as d])
   [wizard.circuit-impl :as c.impl]
   [wizard.circuit-impl-inline :as impl-inline]
   [clojure.set :as set]
   [wizard.circuit.state :as c.state]
   #?(:clj [wizard.circuit.codegen :as codegen])
   #?(:clj [wizard.config.core :as config])
   [wizard.data-source :as d.src]
   #?(:clj [wizard.lmdb.circuit-state :as l])
   #?(:clj [wizard.rocksdb.circuit-state :as r]))
  #?(:clj
     (:import
      (java.net
       URI)
      (java.nio.file
       Files
       LinkOption
       Path
       Paths)
      (java.nio.file.attribute
       PosixFilePermissions))))


(defonce ^:private data-source (atom nil))

(defonce ^:private circuits (atom {}))

(defonce ^:private subscriptions (atom {}))

(defonce ^:private ccircuits (atom {}))

(def ^:dynamic *debug-transact* false)

#?(:clj (set! *warn-on-reflection* true))

(declare get-view)

#_(defn- process-tx
  [tx-data views-fired]
  (when *debug-transact*
    (prn "processing" tx-data "views fired" views-fired))
  (let [change-sets (into {}
                          (map
                           (fn [[id {:keys [circuit state]}]]
                             (when *debug-transact*
                               (prn "id" id))
                             (let [output (if (some? state)
                                            (circuit state tx-data)
                                            (circuit tx-data))
                                   asserts (into []
                                                 (comp
                                                  (filter #(true? (last %)))
                                                  (map butlast)
                                                  (map vec))
                                                 output)
                                   retracts (into []
                                                  (comp
                                                   (filter #(false? (last %)))
                                                   (map butlast)
                                                   (map vec))
                                                  output)]
                               (when *debug-transact*
                                 (prn "asserts" asserts "retracts" retracts))
                               (when (seq output)
                                 [id {:asserts asserts :retracts retracts}])))
                           @circuits))]
    (reduce
     (fn [[tx views] [id {:keys [asserts retracts]}]]
       (when *debug-transact*
         (prn "id" id))
       (let [new-tx (when (or (seq asserts)
                              (seq retracts))
                      (reduce
                       #(into %1 (%2 asserts retracts (get-view id)))
                       []
                       (get @subscriptions id)))]
         (when *debug-transact*
           (prn "new-tx" new-tx))
         [(into tx new-tx)
          (if (seq new-tx)
            (conj views id)
            views)]))
     [[] #{}]
     change-sets)))


#_(defn- transact* [tx data-source]
  (loop [db (d.src/get-db data-source) tx tx total-tx tx views-fired #{}]
    (let [{:keys [tx-data db-after]} (d.src/with data-source db tx)
          [new-tx new-views-fired] (process-tx tx-data views-fired)
          already-fired (set/intersection views-fired new-views-fired)]
      (assert (empty? already-fired) (str "Views fired more than once!" already-fired))
      (if (seq new-tx)
        (recur db-after
               new-tx
               (into total-tx new-tx)
               (into views-fired new-views-fired))
        total-tx))))


(defn- process-tx
  [tx-data views-fired]
  (when *debug-transact*
    (prn "processing" tx-data "views fired" views-fired))
  (let [change-sets (into {}
                          (map
                           (fn [[id {:keys [circuit state]}]]
                             (when *debug-transact*
                               (prn "id" id))
                             (let [output (if (some? state)
                                            (circuit state tx-data)
                                            (circuit tx-data))
                                   asserts (into []
                                                 (comp
                                                  (filter #(true? (last %)))
                                                  (map butlast)
                                                  (map vec))
                                                 output)
                                   retracts (into []
                                                  (comp
                                                   (filter #(false? (last %)))
                                                   (map butlast)
                                                   (map vec))
                                                  output)]
                               (when *debug-transact*
                                 (prn "asserts" asserts "retracts" retracts))
                               (when (seq output)
                                 [id {:asserts asserts :retracts retracts}])))
                           @circuits))]
    (reduce
     (fn [[tx views] [id {:keys [asserts retracts]}]]
       (when *debug-transact*
         (prn "id" id))
       (let [new-tx (when (or (seq asserts)
                              (seq retracts))
                      (reduce
                       #(into %1 (%2 asserts retracts (get-view id)))
                       []
                       (get @subscriptions id)))]
         (when *debug-transact*
           (prn "new-tx" new-tx))
         [(into tx new-tx)
          (if (seq new-tx)
            (conj views id)
            views)]))
     [[] #{}]
     change-sets)))


(defn- transact* [tx data-source]
  (loop [db (d.src/get-db data-source) tx tx total-tx tx views-fired #{}]
    (let [{:keys [tx-data db-after]} (d.src/with data-source db tx)
          [new-tx new-views-fired] (process-tx tx-data views-fired)
          already-fired (set/intersection views-fired new-views-fired)]
      (assert (empty? already-fired) (str "Views fired more than once!" already-fired))
      (if (seq new-tx)
        (recur db-after
               new-tx
               (into total-tx new-tx)
               (into views-fired new-views-fired))
        total-tx))))



(defn transact
  ([tx]
   (transact tx @data-source))
  ([tx data-source]
   (assert (some? data-source) "No data source set!")
   (doseq [[_ {:keys [state]}] @circuits]
     (c.state/start-checkpoint! state))
   (try
     (d.src/transact data-source (transact* tx data-source))
     (catch #?(:clj Exception :cljs js/Error) e
       (prn "rolling back circuits")
       (doseq [[_ {:keys [state]}] @circuits]
         (c.state/rollback-to-checkpoint! state))
       (prn "rolled back")
       (throw e))
     (finally
       (doseq [[_ {:keys [state]}] @circuits]
         (c.state/stop-checkpoint! state)
         (c.state/cleanup-checkpoint! state))))))


(defn set-data-source!
  [source]
  (reset! data-source source))


(defn add-view
  [id query
   & {:keys [storage-type args data-dir rules sync?] :or {args {} rules [] sync? true}}]
  (let [ccircuit (c/build-circuit query rules)
        compiled-circuit (c.impl/reify-circuit ccircuit)
        c-state #?(:clj (case storage-type
                          :wizard.storage/lmdb
                          (l/lmdb-state data-dir ccircuit)
                          :wizard.storage/rocksdb
                          (r/rocksdb-state data-dir ccircuit)
                          (c.state/atom-state ccircuit))
                   :cljs (c.state/atom-state ccircuit))]
    (swap! ccircuits assoc id ccircuit)
    (swap! circuits assoc id {:circuit compiled-circuit :state c-state})
    (swap! subscriptions assoc id [])
    (when sync?
      (let [sync-body (fn []
                        (loop [datoms (d.src/datoms @data-source :eavt)]
                          (let [to-process (take 1000 datoms)
                                {:keys [circuit state]} (get @circuits id)]
                            (circuit state to-process)
                            (if-let [remaining (seq (drop 1000 datoms))]
                              (recur remaining)
                              (c.state/get-view state)))))]
        #?(:clj (future (sync-body))
           :cljs (sync-body))))))


(defn get-last-processed-tx
  [circuit-id]
  (c.state/get-last-processed-tx
    (get-in @circuits [circuit-id :state])))


(defn sync-view
  ([circuit-id]
   (sync-view circuit-id @data-source))
  ([circuit-id data-source]
   (sync-view circuit-id data-source (get-last-processed-tx circuit-id)))
  ([circuit-id data-source last-processed]
   (let [sync-body
         (fn []
           (loop [datoms (if last-processed
                           (d.src/datoms-since-tx-id data-source last-processed)
                           (d.src/datoms data-source :eavt))]
             (let [to-process (take 1000 datoms)
                   to-process (if (= :datomic (d.src/get-source-type data-source))
                                #?(:clj
                                   (mapv
                                    (fn [[e a v tx added?]]
                                      [e (d/ident (d/db (-> data-source :ctx :conn)) a) v tx added?])
                                    to-process)
                                   :cljs [])
                                to-process)
                   {:keys [circuit state]} (get @circuits circuit-id)]
               (circuit state to-process)
               (if-let [remaining (seq (drop 1000 datoms))]
                 (recur remaining)
                 (c.state/get-view state)))))]
     #?(:clj (future (sync-body))
        :cljs (sync-body)))))

(defn sync-all-views
  ([]
   (sync-all-views @data-source))
  ([data-source]
   (let [sync-body
         (fn []
           (doseq [[circuit-id {:keys [circuit state]}] @circuits]
             (let [last-processed (get-last-processed-tx circuit-id)]
               (loop [datoms (if last-processed
                               (d.src/datoms-since-tx-id data-source last-processed)
                               (d.src/datoms data-source :eavt))]
                 (let [to-process (take 1000 datoms)
                       to-process (if (= :datomic (d.src/get-source-type data-source))
                                    #?(:clj (mapv
                                             (fn [[e a v tx added?]]
                                               [e (d/ident (d/db (-> data-source :ctx :conn)) a) v tx added?])
                                             to-process)
                                       :cljs [])
                                    to-process)]
                   (circuit state to-process)
                   (if-let [remaining (seq (drop 1000 datoms))]
                     (recur remaining)
                     true))))))]
     #?(:clj (future (sync-body))
        :cljs (sync-body)))))

(defn add-compiled-view
  [id {:keys [circuit circuit-fn circuit-state data-dir storage-type]}
   & {:keys [args] :or {args {}}}]
  (let [prev-state (get-in @circuits [id :state])
        _ (when prev-state
            (c.state/close prev-state))
        c-state (or
                 circuit-state
                 #?(:clj (case storage-type
                           :wizard.storage/lmdb
                           (l/lmdb-state data-dir circuit)
                           :wizard.storage/rocksdb
                           (r/rocksdb-state data-dir circuit)
                           (c.state/atom-state circuit))
                    :cljs (c.state/atom-state circuit)))]
    (swap! circuits assoc id {:circuit circuit-fn :state c-state})
    (swap! subscriptions assoc id [])))


(defn get-view
  [id]
  (c.state/get-view (get-in @circuits [id :state])))


(defn subscribe-to-view
  [id callback]
  (swap! subscriptions update id #(conj % callback)))


(defn add+subscribe-to-view
  "Creates a view and immediately subscribes a callback to it.

  Args:
    conn     - A DataScript connection
    id       - A unique identifier for the view
    callback - A function called with (asserts, retracts, view) on changes
    query    - A Datalog query in the form [:find ... :where ...]
    args     - Additional arguments passed to add-view (e.g., :args, :rules)

  This is a convenience function that combines add-view and subscribe-to-view."
  [conn id callback query & args]
  (apply add-view conn id query args)
  (subscribe-to-view id callback))


(defn reset-all
  "Resets all views and subscriptions to empty state.

  This clears all registered views, circuits, and subscription callbacks.
  Useful for testing or cleaning up state."
  []
  (reset! subscriptions {})
  (reset! circuits {}))


#?(:clj (def datomic-source d.src/datomic-source))

#?(:clj
   (defn load-precompiled-conf
     "Like `load-from-conf`, but instead of runtime-eval'ing `reify-circuit`,
     loads pre-generated source files produced by `wizard.circuit.codegen/generate!`
     and installs each circuit's pre-baked function via `add-compiled-view`.

     Each circuit lives in its own namespace `<prefix>.<circuit-id>` and defines
     `circuit-fn`. When :wizard/circuit-ns-prefix is set, child nses are loaded
     via `require`; otherwise child files are `load-file`d from the workspace.

     `generate!` is invoked first (idempotent): it only touches artifacts whose
     query source has actually changed or whose child file is missing/stale.
     Set `:reload? true` to force reload of already-loaded child namespaces.
     Set `:force? true` to force regeneration of all circuits."
     [{:wizard/keys [workspace-dir circuits circuit-ns-prefix] :as conf} & {:keys [reload? force?]}]
     (config/ensure-config-valid conf)
     (codegen/generate! conf :force? force?)
     (let [data-dir (.resolve (Paths/get (URI/create (str "file://" workspace-dir)))
                              "data")
           edn-dir  (.resolve (Paths/get (URI/create (str "file://" workspace-dir)))
                              "definitions")]
       (doseq [[c-name {:wizard.storage/keys [type]}] circuits]
         (let [child-ns   (codegen/child-ns-sym conf c-name)
               _          (if circuit-ns-prefix
                            (if reload?
                              (require child-ns :reload)
                              (require child-ns))
                            (load-file (.getAbsolutePath ^java.io.File (codegen/child-file conf c-name))))
               circuit-fn @(or (ns-resolve child-ns 'circuit-fn)
                               (throw (ex-info "Generated ns missing `circuit-fn`"
                                               {:ns child-ns :id c-name})))
               c-edn-path (.resolve ^Path edn-dir (str (name c-name) ".edn"))
               circuit    (c.utils/edn->circuit
                           (edn/read-string (slurp (-> c-edn-path (.toAbsolutePath) (.toString)))))
               c-data-path (.resolve ^Path data-dir (name c-name))]
           (add-compiled-view
            c-name
            {:circuit circuit
             :circuit-fn circuit-fn
             :storage-type type
             :data-dir (-> c-data-path (.toAbsolutePath) (.toString))}))))))


#?(:clj
   (defn load-from-conf
     [{:wizard/keys [workspace-dir circuits] :as conf}]
     (config/ensure-config-valid conf)
     (let [main-path (Paths/get (URI/create (str "file://" workspace-dir)))
           edn-path (.resolve ^Path main-path "definitions")
           circuits-path (.resolve ^Path main-path "circuits")
           data-path (.resolve ^Path main-path "data")]
       (doseq [path [main-path edn-path data-path circuits-path]]
         (Files/createDirectories
          path (into-array
                [(PosixFilePermissions/asFileAttribute
                  (PosixFilePermissions/fromString "rwxr-xr--"))])))
       (doseq [[c-name {:wizard.circuit/keys [query rules] :wizard.storage/keys [type]}]
               circuits]
         (let [c-data-path (.resolve ^Path data-path (name c-name))
               c-edn-path (.resolve ^Path edn-path (str (name c-name) ".edn"))
               data-exists? (Files/exists c-data-path (into-array LinkOption []))
               edn-exists? (Files/exists c-edn-path (into-array LinkOption []))
               edn-path-str (-> c-edn-path (.toAbsolutePath) (.toString))
               data-path-str (-> c-data-path (.toAbsolutePath) (.toString))
               circuit (if edn-exists?
                         (c.utils/edn->circuit (edn/read-string (slurp edn-path-str)))
                         (c/build-circuit query rules))]
           (when (and data-exists? (not edn-exists?))
             (throw (ex-info (str "Circuit data found but not the definition! Please delete " c-data-path) {:circuit c-name})))
           (when (not edn-exists?)
             (spit edn-path-str (pr-str (c.utils/circuit->edn circuit))))
           (when (not data-exists?)
             (Files/createDirectories
              data-path (into-array
                         [(PosixFilePermissions/asFileAttribute
                           (PosixFilePermissions/fromString "rwxr-xr--"))])))
           (add-compiled-view
            c-name
            {:circuit circuit
             :circuit-fn (eval `(impl-inline/reify-circuit ~circuit))
             :storage-type type
             :data-dir data-path-str}))))))


(comment
  (do
    (def movie-schema [{:db/ident :movie/title
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one
                        :db/doc "The title of the movie"}

                       {:db/ident :movie/genre
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one
                        :db/doc "The genre of the movie"}

                       {:db/ident :movie/release-year
                        :db/valueType :db.type/long
                        :db/cardinality :db.cardinality/one
                        :db/doc "The year the movie was released in theaters"}])

    (def first-movies [{:movie/title "The Goonies"
                        :movie/genre "action/adventure"
                        :movie/release-year 1985}
                       {:movie/title "Commando"
                        :movie/genre "action/adventure"
                        :movie/release-year 1985}
                       {:movie/title "Repo Man"
                        :movie/genre "punk dystopia"
                        :movie/release-year 1984}])
    (def uri "datomic:mem://mbrainz-1968-1973")
    (d/create-database uri)
    ;(d/delete-database uri)
    (def conn (d/connect uri))
    @(d/transact conn movie-schema)
    @(d/transact conn first-movies))

  (def query
    '[:find ?title
      :where
      [?movie :movie/title ?title]
      [?movie :movie/genre "action/adventure"]
      [?movie :movie/release-year ?year]
      [(>= ?year 1980)]])

  (d/q query (d/db conn))

  (d/q
   '[:find (pull ?m [:movie/title]) (pull ?m2 [:movie/title])
     :where
     [?m :movie/title "Commando"]
     [?m2 :movie/genre "action/adventure"]
     (or-join [?m ?m2]
              [?m :movie/release-year 1985]
              [?m2 :movie/title "The Goonies"])]
   (d/db conn))

  (def config
    {:wizard/workspace-dir "/tmp/my-circuits"
     :wizard/circuits
     {:action-movies-1980s
      {:wizard.circuit/name "1980s Action"
       :wizard.storage/type :wizard.storage/rocksdb
       :wizard.circuit/query query}}})

  (def d-source (wizard.core/datomic-source conn))
  (wizard.core/set-data-source! d-source)
  (wizard.core/load-from-conf config)
  (wizard.core/sync-view :action-movies-1980s d-source)
  (wizard.core/get-view :action-movies-1980s)

  (let [goonies-id (d/q '[:find ?id . :where [?id :movie/title "The Goonies"]] (d/db conn))]
    (d/transact
     conn
     [{:movie/title "Predator"
       :movie/genre "action/adventure"
       :movie/release-year 1987}
      [:db/add goonies-id :movie/genre "adventure"]]))
  (wizard.core/sync-view :action-movies-1980s d-source)
  ;; includes predator, excludes goonies
  (wizard.core/get-view :action-movies-1980s))
