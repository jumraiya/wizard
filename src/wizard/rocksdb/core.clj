(ns wizard.rocksdb.core
  (:require
    [clojure.java.io :as io]
    [wizard.codec :as codec]
    [wizard.zset :as zs])
  (:import
    (java.util
      ArrayList
      Arrays)
    (org.rocksdb
      BlockBasedTableConfig
      BloomFilter
      ColumnFamilyDescriptor
      ColumnFamilyHandle
      ColumnFamilyOptions
      DBOptions
      Options
      ReadOptions
      RocksDB
      RocksIterator
      Slice
      WriteBatch
      WriteOptions)))


(defn open-db
  ([dir]
   (open-db dir {}))
  ([dir {:keys [col-families col-options]}]
   (let [;; table-options (doto (BlockBasedTableConfig.)
         ;;                 (.setFilterPolicy (BloomFilter. 10)))
         opts (doto (Options.)
                (.setCreateIfMissing true)
                (.setCreateMissingColumnFamilies true)
                (.setMaxBackgroundJobs 10)
                ;; (.setDbWriteBufferSize (* 1024 1024 1024 10))
                ;; (.setTableFormatConfig table-options)
                ;; (.useCappedPrefixExtractor prefix-len)
                )

         [col-families col-descs] (when col-families
                                    [(into [{:col-name :default}]
                                           col-families)
                                     (into
                                       [(ColumnFamilyDescriptor.
                                          RocksDB/DEFAULT_COLUMN_FAMILY
                                          (or col-options (ColumnFamilyOptions.)))]
                                       (mapv #(ColumnFamilyDescriptor.
                                                (.getBytes (name (:col-name %)))
                                                (ColumnFamilyOptions.))
                                             col-families))])
         col-handles (ArrayList.)
         db (cond
              col-descs (RocksDB/open (DBOptions. opts) dir col-descs col-handles)
              :else (RocksDB/open opts dir))]
     {:db db
      :col-handles (into {}
                         (map (fn [[idx {:keys [col-name]}]]
                                [(name col-name) (.get col-handles idx)]))
                         (map-indexed vector col-families))})))


(defn put
  [{:keys [db col-handles]} k v & [col-name]]
  (if col-name
    (.put ^RocksDB db
          ^ColumnFamilyHandle (get col-handles (name col-name))
          (codec/encode k) (codec/encode [v]))
    (.put ^RocksDB db (codec/encode k) (codec/encode [v]))))


(defn getv
  [{:keys [db col-handles]} k & [col-name]]
  (first (some-> (if col-name
                   (.get ^RocksDB db
                         ^ColumnFamilyHandle (get col-handles (name col-name))
                         (codec/encode k))
                   (.get ^RocksDB db (codec/encode k)))
                 codec/decode)))


(defn batch-update
  [ctx {:keys [puts dels]} & [opts]]
  (with-open [^WriteBatch batch (WriteBatch.)]
    (doseq [[k v] puts]
      (.put batch ^bytes (codec/encode k) ^bytes (first (codec/encode-val v))))
    (doseq [k dels]
      (.delete batch ^bytes (codec/encode k)))
    (.write ^RocksDB (:db ctx) ^WriteOptions (or opts (WriteOptions.)) batch)))


(defn batch-update-cols
  [ctx col-updates & [opts]]
  (with-open [^WriteBatch batch (WriteBatch.)]
    (doseq [[col {:keys [puts dels]}] col-updates]
      (let [^ColumnFamilyHandle handle (-> ctx :col-handles (get (name col)))]
        (doseq [[k v] puts]
          (.put batch handle (codec/encode k) (codec/encode [v])))
        (doseq [k dels]
          (.delete batch handle (codec/encode k)))))
    (.write ^RocksDB (:db ctx) ^WriteOptions (or opts (WriteOptions.)) batch)))


(defn- get-prefix-upper-bound
  [^bytes prefix-bytes]
  (loop [i (dec (alength prefix-bytes))]
    (if (not= 0xFF (aget prefix-bytes i))
      (let [^bytes bound (Arrays/copyOfRange prefix-bytes 0 (int (inc i)))]
        (aset bound i (unchecked-byte (inc (aget bound i))))
        (Slice. bound))
      (when (> i 0)
        (recur (dec i))))))


(defn prefix-slice
  [{:keys [db col-handles]} prefix & [col-name]]
  (let [^bytes prefix-bytes (codec/encode prefix)
        res (transient [])]
    (with-open [^Slice upper-bound (get-prefix-upper-bound prefix-bytes)
                ^ReadOptions read-opts (doto (ReadOptions.)
                                         (.setIterateUpperBound upper-bound))
                ^RocksIterator it
                (if col-name
                  (.newIterator ^RocksDB db
                                ^ColumnFamilyHandle (get col-handles (name col-name))
                                read-opts)
                  (.newIterator ^RocksDB db read-opts))]
      (.seek it prefix-bytes)
      (while (.isValid it)
        (conj! res
               [(codec/decode (.key it))
                (first (codec/decode (.value it)))])
        (.next it)))
    (persistent! res)))


(defn- prefix-up-to-wildcard
  "Drops everything from the first :* on. The encoding has no wildcard - :* is an
  ordinary keyword, and keywords sort after strings - but \"the rest is
  unconstrained\" is exactly what a shorter byte prefix already means."
  [k]
  (vec (take-while #(not= :* %) k)))

(defn prefix-range-slice
  [{:keys [db col-handles]} start-prefix end-prefix & [col-name]]
  (let [^bytes start-prefix-bytes (codec/encode (prefix-up-to-wildcard start-prefix))
        end-prefix (prefix-up-to-wildcard end-prefix)
        lower-bound (Slice. start-prefix-bytes)
        upper-bound (when (seq end-prefix)
                      (get-prefix-upper-bound (codec/encode end-prefix)))
        read-opts (doto (ReadOptions.)
                    (.setIterateLowerBound lower-bound))
        res (transient [])]
    (try
      (when upper-bound
        (.setIterateUpperBound read-opts ^Slice upper-bound))
      (with-open [^RocksIterator it
                  (if col-name
                    (.newIterator ^RocksDB db
                                  ^ColumnFamilyHandle (get col-handles (name col-name))
                                  read-opts)
                    (.newIterator ^RocksDB db read-opts))]
        (.seek it start-prefix-bytes)
        (while (.isValid it)
          (conj! res
                 [(codec/decode (.key it))
                  (first (codec/decode (.value it)))])
          (.next it)))
      (persistent! res)
      (finally
        (.close lower-bound)
        (some-> ^Slice upper-bound .close)
        (.close read-opts)))))




(defn- new-iterator
  ^RocksIterator [{:keys [db col-handles]} ^ReadOptions read-opts col-name]
  (if col-name
    (.newIterator ^RocksDB db
                  ^ColumnFamilyHandle (get col-handles (name col-name))
                  read-opts)
    (.newIterator ^RocksDB db read-opts)))


(defn count-keys
  "Counts the keys in a column family. RocksDB can only estimate a key count
  without a scan, so an exact one has to walk them - but nothing is decoded."
  [ctx & [col-name]]
  (with-open [^ReadOptions read-opts (ReadOptions.)
              ^RocksIterator it (new-iterator ctx read-opts col-name)]
    (.seekToFirst it)
    (loop [n 0]
      (if (.isValid it)
        (do (.next it)
            (recur (inc n)))
        n))))


(defn index-range-slice
  "The entries at indices [start, end) in key order. Keys before start are
  stepped over without decoding, and the scan stops at end rather than reading
  the rest of the column family."
  [ctx start end & [col-name]]
  (let [res (transient [])]
    (with-open [^ReadOptions read-opts (ReadOptions.)
                ^RocksIterator it (new-iterator ctx read-opts col-name)]
      (.seekToFirst it)
      (loop [i 0]
        (when (and (.isValid it) (< i start))
          (.next it)
          (recur (inc i))))
      (loop [i start]
        (when (and (.isValid it) (< i end))
          (conj! res
                 [(codec/decode (.key it))
                  (first (codec/decode (.value it)))])
          (.next it)
          (recur (inc i)))))
    (persistent! res)))


(defn get-all
  [{:keys [db col-handles]} & [col-name]]
  (let [res (transient [])]
    (with-open [^ReadOptions read-opts (ReadOptions.)
                ^RocksIterator it (if col-name
                                    (.newIterator ^RocksDB db
                                                  ^ColumnFamilyHandle (get col-handles (name col-name))
                                                  read-opts)
                                    (.newIterator ^RocksDB db read-opts))]
      (.seek it ^bytes (byte-array [0x00]))
      (while (.isValid it)
        (conj! res [(codec/decode (.key it))
                    (first (codec/decode (.value it)))])
        (.next it)))
    (persistent! res)))


;; (defn prefix-slice [db prefix]
;;   (let [encoded (codec/encode prefix)
;;         res (transient [])]
;;     (with-open [opts (doto (ReadOptions.)
;;                        (.setPrefixSameAsStart true))
;;                 it ^RocksIterator (.newIterator db opts)]
;;       (.seek it encoded)
;;       (while (.isValid it)
;;         (conj! res (zs/->ZSetVecEntry (codec/decode (.key it)) (codec/decode (.value it))))
;;         (.next it))
;;       (persistent! res))))

;; (defn prefix-slice-2 [dir prefix]
;;   (let [encoded (codec/encode prefix)
;;         res (transient [])]
;;     (with-open [db (get-db dir (alength encoded))
;;                 opts (doto (ReadOptions.)
;;                        (.setPrefixSameAsStart true))
;;                 it ^RocksIterator (.newIterator db opts)]
;;       (.seek it encoded)
;;       (while (.isValid it)
;;         (conj! res (zs/->ZSetVecEntry (codec/decode (.key it)) (codec/decode (.value it))))
;;         (.next it))
;;       (persistent! res))))


(defn create-column-family
  [^RocksDB db col-name]
  (let [^String col-name (if (or (keyword? col-name)
                                 (symbol? col-name))
                           (name col-name)
                           col-name)]
    (.createColumnFamily
      db
      (ColumnFamilyDescriptor. (.getBytes col-name)
                               (ColumnFamilyOptions.)))))


(defn multi-get
  [^RocksDB db ks]
  (let [byte-keys (java.util.ArrayList. ^java.util.Collection
                   (mapv codec/encode ks))
        results (.multiGetAsList db byte-keys)]
    (into {}
          (keep (fn [[k v]] (when v [k (first (codec/decode v))])))
          (map vector ks results))))


(comment
  (def ctx (open-db "/tmp/rocksdb"
                    {:col-families
                     [{:col-name 'integrate-232}
                      {:col-name 'integrate-433}]}))
  (.close (:db ctx))
  (put (:db ctx) ['integrate-232 :asd "232" 221.21] [true])
  ;;fail
  (batch-update-cols ctx
                     {'integrate-232 {:puts [[[:asd "232" 221.21] [true]]]}})

  (prefix-slice ctx [:asd] 'integrate-232)

  (prefix-slice ctx ['integrate-232])

  (put db ['integrate-232 :asd "afasc" 43232] [true])
  (put db ['integrate-232 :vdsdv "bffb" 3432.22] [false])

  (getv (:db ctx) ['integrate-232 :asd "232" 221.21])
  (batch-update db {:puts [[['integrate-232 :asd "232" 221.21] [true]]
                           [['integrate-232 :asd "afasc" 43232] [true]]
                           [['integrate-232 :vdsdv "bffb" 3432.22] [false]]]})

  (multi-get db [['integrate-232 :asd "232" 221.21]
                 ['integrate-232 :vdsdv "bffb" 3432.22]])
  (prefix-slice (:db ctx) nil)
  (prefix-slice-2 "/tmp/rocksdb" ['integrate-232 :asd])

  (create-column-family db 'integrate-2322)
  (get-all ctx 'integrate-232)
  (getv db ['integrate-232 :asd "232" 221.21]))
