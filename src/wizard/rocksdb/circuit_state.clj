(ns wizard.rocksdb.circuit-state
  (:require
    [caudex.dbsp :as dbsp]
    [caudex.graph :as g]
    [caudex.utils :as c.utils]
    [clojure.core.reducers :as r]
    [org.replikativ.persistent-sorted-set :as sset]
    [wizard.circuit.state :as st]
    [wizard.rocksdb.core :as rocksdb]
    [wizard.zset :as zs])
  (:import
    (org.rocksdb
      BlockBasedTableConfig
      ColumnFamilyOptions
      LRUCache)
    (java.util Base64)
    (wizard.circuit.state
     OpStateRef)))


(defn- get-op-state [ctx tx op-id]
  (let [v (or (clojure.core/get tx op-id) (sset/sorted-set))]
    (if (instance? OpStateRef v)
      (or (when (contains? (:col-handles ctx) (name (:ref-op-id v)))
            (into (sset/sorted-set)
                  (map (fn [[k v]] (zs/->ZSetVecEntry k v)))
                  (rocksdb/get-all ctx (:ref-op-id v))))
          (sset/sorted-set))
      (let [base (or (when (contains? (:col-handles ctx) (name op-id))
                       (into (sset/sorted-set)
                             (map (fn [[k v]] (zs/->ZSetVecEntry k v)))
                             (rocksdb/get-all ctx op-id)))
                     v)]
        (if (contains? (:deltas tx) op-id)
          (st/merge-delta base (get-in tx [:deltas op-id]))
          base)))))


(defrecord RocksDBState
           [ctx opts]

  st/CircuitState

  (init-tx [_] {})

  (getv
    [_this op-id]
    (into []
          (map (fn [[k v]] (zs/->ZSetVecEntry k v)))
          (rocksdb/get-all ctx op-id)))

  (getv
    [_this tx op-id]
    (get-op-state ctx tx op-id))

  (slice
    [_this op-id lookup-key]
    (let [lk (filterv #(not= :* %) lookup-key)]
      (into (sset/sorted-set)
            (map (fn [[k v]] (zs/->ZSetVecEntry k v)))
            (rocksdb/prefix-slice ctx lk op-id))))

  (slice
    [_this tx op-id lookup-key]
    (let [tx-val (clojure.core/get tx op-id)]
      (if (and (some? tx-val) (not (instance? OpStateRef tx-val)))
        ;; Data is in tx map (filter/join/map/neg ops) - slice in memory
        (let [entry (zs/->ZSetVecEntry (vec (butlast lookup-key)) (last lookup-key))]
          (sset/slice tx-val entry entry))
        (let [prefix-op (if (instance? OpStateRef tx-val)
                          (:ref-op-id tx-val)
                          op-id)
              lk (filterv #(not= :* %) lookup-key)
              base (into (sset/sorted-set)
                         (map (fn [[k v]] (zs/->ZSetVecEntry k v)))
                         (rocksdb/prefix-slice ctx lk prefix-op))
              deltas (when (and (contains? (:deltas tx) prefix-op) (= prefix-op op-id))
                       (into (sset/sorted-set)
                             (sset/slice (get-in tx [:deltas prefix-op])
                                         lookup-key lookup-key)))]
          (if (seq deltas)
            (st/merge-delta base deltas)
            base)))))

  (put [_ tx op-id zset] (assoc tx op-id zset))

  (add [_ tx op-id delta] (assoc-in tx [:deltas op-id] delta))

  (set-query [_ query]
    (rocksdb/put ctx [:query] (str query) :meta))

  (get-query [_]
    (read-string (str (rocksdb/getv ctx [:query] :meta))))

  (store-fn-sha [_ sha]
    (if (some? (rocksdb/getv ctx [:fn-sha] :meta))
      (throw (Exception. "Function SHA already set!"))
      (let [sha (.encodeToString
                 (Base64/getEncoder)
                 sha)]
        (rocksdb/put ctx [:fn-sha] sha :meta))))

  (get-fn-sha [_]
    (when-let [sha (rocksdb/getv ctx [:fn-sha] :meta)]
      (.decode (java.util.Base64/getDecoder)
               sha)))

  (commit
    [_this tx]
    (let [commits (reduce
                   (fn [commits [op-id delta]]
                     (conj
                      commits
                      [op-id
                       (reduce
                        (fn build-commit [batch row]
                          (let [cur-wt (rocksdb/getv ctx (:tuple row) op-id)]
                            (if (:initializing? opts)
                              (update batch :puts #(conj % [(:tuple row) (:wt row)]))
                              (cond
                                (true? (:wt row))
                                (update batch :puts #(conj % [(:tuple row) (:wt row)]))
                                (and cur-wt (false? (:wt row)))
                                (update batch :dels #(conj % (:tuple row)))
                                :else batch))))
                        {:puts [] :dels []}
                        delta)]))
                   {}
                   (:deltas tx))]
      (rocksdb/batch-update-cols
       ctx
       (let [tx-id (some-> tx :tx-data last (nth 3))]
         (cond-> commits
           :always
           (conj
            [:default
             (reduce
              (fn [batch row]
                (let [cur-wt (rocksdb/getv ctx (:tuple row) :default)]
                  (cond
                    (nil? cur-wt) (update batch :puts #(conj %  [(:tuple row) true]))
                    (not= cur-wt (:wt row)) (update batch :dels #(conj % (:tuple row))))))
              {:puts [] :dels []}
              (get tx (:output-op opts)))])
           tx-id
           (conj [:meta {:puts [[[:last-processed-tx] tx-id]]}]))))))

  (get-result
    [_this]
    (into []
          (map first)
          (rocksdb/get-all ctx :default)))

  (get-result-range
    [_ from to]
    (into (sset/sorted-set)
          (map first)
          (rocksdb/prefix-range-slice ctx from to :default)))

  (get-result-count
    [_]
    (rocksdb/count-keys ctx :default))

  (get-result-index-range
    [_ start end]
    (into []
          (map first)
          (rocksdb/index-range-slice ctx start end :default)))

  (get-last-processed-tx
    [_]
    (rocksdb/getv ctx [:last-processed-tx] :meta))

  (close
    [_]
    (.close (:db ctx))))


(defn rocksdb-state
  [dir circuit & [opts]]
  (let [last-op (last (c.utils/topsort-circuit circuit))
        cols (into [{:col-name :meta}]
                   (comp
                    (filter
                     #(and (c.utils/is-op? %)
                           (if (:debug? opts)
                             true
                             (= :integrate (dbsp/-get-op-type %)))))
                    (map #(hash-map :col-name (dbsp/-get-id %))))
                   (g/nodes circuit))
        ;; block-cache (LRUCache. (* 2 1024 1024 1024))
        table-conf (when (:initializing? opts)
                     (doto (BlockBasedTableConfig.)
                       ;; (.setBlockCache block-cache)
                       (.setBlockSize (* 32 1024))
                       (.setCacheIndexAndFilterBlocks true)
                       (.setCacheIndexAndFilterBlocksWithHighPriority true)
                       (.setPinL0FilterAndIndexBlocksInCache true)))
        col-options (when (:initializing? opts)
                      (doto (ColumnFamilyOptions.)
                        (.setWriteBufferSize (* 1024 1024 1024))
                        (.setMaxWriteBufferNumber 4)
                        (.setMinWriteBufferNumberToMerge 2)
                        (.setTableFormatConfig table-conf)))]
    (->RocksDBState (rocksdb/open-db dir
                                     (cond-> {:col-families cols}
                                       col-options
                                       (assoc :col-options col-options)))
                    (assoc opts :output-op (dbsp/-get-id last-op)))))
